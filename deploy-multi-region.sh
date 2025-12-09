#!/bin/bash

# Multi-Region Deployment Script for Ledger Platform
# Deploys geo-distributed read-side (CRDB + Flink) across 3 regions

set -e

echo "=============================================="
echo "Multi-Region Ledger Platform Deployment"
echo "=============================================="
echo ""
echo "Architecture:"
echo "  Write: PostgreSQL (single-region, us-east1)"
echo "  CDC:   Flink TaskManagers (3 regions)"
echo "  Read:  CockroachDB (9 nodes across 3 regions)"
echo ""
echo "Regions:"
echo "  - us-east1 (primary)"
echo "  - us-west1"
echo "  - eu-west1"
echo ""

# Configuration
NAMESPACE="ledger-platform"
PRIMARY_REGION="us-east1"
REGIONS=("us-east1" "us-west1" "eu-west1")

log_info() {
    echo -e "\033[0;32m[INFO]\033[0m $1"
}

log_warn() {
    echo -e "\033[1;33m[WARN]\033[0m $1"
}

log_error() {
    echo -e "\033[0;31m[ERROR]\033[0m $1"
}

# Validate prerequisites
log_info "Validating prerequisites..."

# Check for multi-region K8s cluster
if ! kubectl get nodes -o json | grep -q "topology.kubernetes.io/region"; then
    log_error "Multi-region K8s cluster required!"
    log_error "Nodes must have topology.kubernetes.io/region labels"
    echo ""
    echo "To label nodes manually:"
    echo "  kubectl label node <node-name> topology.kubernetes.io/region=us-east1"
    echo "  kubectl label node <node-name> topology.kubernetes.io/zone=us-east1-a"
    exit 1
fi

# Check S3 credentials for Flink checkpoints
if [ -z "$AWS_ACCESS_KEY_ID" ] || [ -z "$AWS_SECRET_ACCESS_KEY" ]; then
    log_warn "AWS credentials not set. Flink checkpoints will be local only."
    log_warn "Set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY for production."
fi

# Create namespace
log_info "Creating namespace..."
kubectl apply -f k8s/namespace.yaml

# Deploy PostgreSQL (single region - us-east1)
log_info "Deploying PostgreSQL in $PRIMARY_REGION..."
kubectl apply -f k8s/postgres/

# Wait for PostgreSQL
log_info "Waiting for PostgreSQL to be ready..."
kubectl wait --for=condition=ready pod -l app=postgres -n $NAMESPACE --timeout=300s

# Deploy CockroachDB (multi-region)
log_info "Deploying CockroachDB across 3 regions..."
kubectl apply -f k8s/cockroachdb/crdb-multi-region-statefulset.yaml

# Wait for CRDB nodes in each region
for region in "${REGIONS[@]}"; do
    log_info "Waiting for CRDB nodes in $region..."
    kubectl wait --for=condition=ready pod \
        -l app=cockroachdb,region=$region \
        -n $NAMESPACE \
        --timeout=600s || log_warn "Some CRDB pods in $region not ready yet"
done

# Initialize CRDB cluster
log_info "Initializing CockroachDB cluster..."
kubectl exec -it cockroachdb-us-east1-0 -n $NAMESPACE -- \
    /cockroach/cockroach init --insecure --host=cockroachdb-us-east1-0.cockroachdb

sleep 10

# Apply multi-region schema
log_info "Applying multi-region schema..."
kubectl exec -i cockroachdb-us-east1-0 -n $NAMESPACE -- \
    /cockroach/cockroach sql --insecure --host=cockroachdb-us-east1-0.cockroachdb \
    < k8s/cockroachdb/crdb-multi-region-init.sql

# Verify regions
log_info "Verifying CRDB regions..."
kubectl exec -it cockroachdb-us-east1-0 -n $NAMESPACE -- \
    /cockroach/cockroach sql --insecure --host=cockroachdb-us-east1-0.cockroachdb \
    --execute="SHOW REGIONS FROM DATABASE ledger_read;"

# Deploy Redis
log_info "Deploying Redis..."
kubectl apply -f k8s/redis/

# Deploy Kafka
log_info "Deploying Kafka..."
kubectl apply -f k8s/kafka/
kubectl wait --for=condition=ready pod -l app=kafka -n $NAMESPACE --timeout=300s

# Deploy Flink with multi-region TaskManagers
log_info "Deploying Flink cluster..."
kubectl apply -f k8s/flink/flink-multi-region-config.yaml
kubectl apply -f k8s/flink/flink-jobmanager.yaml

log_info "Waiting for Flink JobManager..."
kubectl wait --for=condition=ready pod -l component=jobmanager -n $NAMESPACE --timeout=300s

log_info "Deploying Flink TaskManagers across regions..."
kubectl apply -f k8s/flink/flink-multi-region-taskmanagers.yaml

# Wait for TaskManagers in each region
for region in "${REGIONS[@]}"; do
    log_info "Waiting for Flink TaskManagers in $region..."
    kubectl wait --for=condition=ready pod \
        -l component=taskmanager,region=$region \
        -n $NAMESPACE \
        --timeout=300s || log_warn "Some TaskManagers in $region not ready"
done

# Deploy Jaeger
log_info "Deploying Jaeger..."
kubectl apply -f k8s/jaeger/

# Deploy application services
log_info "Deploying application services..."
kubectl apply -f k8s/services/

# Submit Flink CDC job
log_info "Submitting Flink CDC job..."
sleep 15
kubectl apply -f k8s/flink/flink-job-submit.yaml

# Display deployment summary
echo ""
echo "=============================================="
echo "Multi-Region Deployment Summary"
echo "=============================================="
echo ""

log_info "CockroachDB Distribution:"
for region in "${REGIONS[@]}"; do
    count=$(kubectl get pods -n $NAMESPACE -l app=cockroachdb,region=$region --no-headers 2>/dev/null | wc -l)
    echo "  $region: $count nodes"
done

echo ""
log_info "Flink TaskManager Distribution:"
for region in "${REGIONS[@]}"; do
    count=$(kubectl get pods -n $NAMESPACE -l component=taskmanager,region=$region --no-headers 2>/dev/null | wc -l)
    echo "  $region: $count TaskManagers"
done

echo ""
log_info "Data Locality Configuration:"
echo "  - Account IDs 0-2: us-east1"
echo "  - Account IDs 3-5: us-west1"
echo "  - Account IDs 6-9: eu-west1"
echo ""

echo ""
log_info "Expected Read Latencies:"
echo "  - Local region (follower read): < 10ms"
echo "  - Cross-region (leader read):   50-150ms"
echo ""

echo "=============================================="
log_info "Deployment complete!"
echo "=============================================="
echo ""

echo "Next steps:"
echo "  1. Verify CRDB replication:"
echo "     kubectl exec -it cockroachdb-us-east1-0 -n $NAMESPACE -- \\"
echo "       /cockroach/cockroach sql --insecure \\"
echo "       --execute='SELECT * FROM system.replication_stats;'"
echo ""
echo "  2. Check Flink job status:"
echo "     kubectl port-forward -n $NAMESPACE svc/flink-jobmanager 8081:8081"
echo "     open http://localhost:8081"
echo ""
echo "  3. Test geo-distributed reads:"
echo "     # Create account in us-east1 (ID starting with 0-2)"
echo "     # Query from different regions"
echo ""