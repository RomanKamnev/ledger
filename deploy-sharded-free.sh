#!/bin/bash

set -e

echo "=============================================="
echo "Free Application-Level Sharding Deployment"
echo "=============================================="
echo ""
echo "Deploying 3 independent CRDB clusters"
echo "NO Enterprise license required!"
echo ""

NAMESPACE="ledger-platform"

log_info() {
    echo -e "\033[0;32m[INFO]\033[0m $1"
}

log_warn() {
    echo -e "\033[1;33m[WARN]\033[0m $1"
}

# Create namespace
log_info "Creating namespace..."
kubectl apply -f k8s/namespace.yaml

# Deploy sharded CRDB clusters
log_info "Deploying 3 independent CRDB shards..."
kubectl apply -f k8s/cockroachdb/crdb-sharded-free.yaml

# Wait for each shard
for shard in us-east1 us-west1 eu-west1; do
    log_info "Waiting for shard $shard..."
    kubectl wait --for=condition=ready pod \
        -l app=cockroachdb,shard=$shard \
        -n $NAMESPACE \
        --timeout=300s || log_warn "Some pods in $shard not ready"
done

# Initialize each shard independently
log_info "Initializing shard schemas..."

for shard in us-east1 us-west1 eu-west1; do
    log_info "Initializing $shard..."

    # Init cluster
    kubectl exec cockroachdb-shard-${shard}-0 -n $NAMESPACE -- \
        /cockroach/cockroach init --insecure --host=cockroachdb-shard-${shard}-0.cockroachdb-shard-${shard} || true

    sleep 5

    # Create schema
    kubectl exec -i cockroachdb-shard-${shard}-0 -n $NAMESPACE -- \
        /cockroach/cockroach sql --insecure << 'SQL'
CREATE DATABASE IF NOT EXISTS ledger_read;
USE ledger_read;

CREATE TABLE IF NOT EXISTS account_balances (
    account_id UUID PRIMARY KEY,
    available_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    pending_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    reserved_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    last_entry_id BIGINT NOT NULL,
    last_updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 0
);

-- No multi-region features - this is FREE!
SELECT 'Shard initialized successfully' as status;
SQL

    log_info "Shard $shard initialized"
done

echo ""
echo "=============================================="
echo "Deployment Summary"
echo "=============================================="
echo ""

log_info "CRDB Shards:"
for shard in us-east1 us-west1 eu-west1; do
    count=$(kubectl get pods -n $NAMESPACE -l app=cockroachdb,shard=$shard --no-headers 2>/dev/null | wc -l)
    echo "  $shard: $count nodes (independent cluster)"
done

echo ""
log_info "Shard Routing Strategy:"
echo "  Account ID 0-4xxxxx... → us-east1"
echo "  Account ID 5-9xxxxx... → us-west1"
echo "  Account ID a-fxxxxx... → eu-west1"
echo ""

echo "Cost Comparison:"
echo "  Enterprise Multi-Region: \$10-50K/year"
echo "  Application Sharding:    FREE"
echo ""

echo "=============================================="
log_info "Deployment complete!"
echo "=============================================="
echo ""

echo "Test sharding:"
echo ""
echo "  # Account in us-east1 (ID starts with 0-4)"
echo "  curl http://\$(minikube ip):30080/api/v1/balance/sharded/00000000-0000-0000-0000-000000000001"
echo "  # Check X-Shard header in response"
echo ""
echo "  # Account in us-west1 (ID starts with 5-9)"
echo "  curl http://\$(minikube ip):30080/api/v1/balance/sharded/55555555-0000-0000-0000-000000000001"
echo ""
echo "  # Account in eu-west1 (ID starts with a-f)"
echo "  curl http://\$(minikube ip):30080/api/v1/balance/sharded/aaaaaaaa-0000-0000-0000-000000000001"
echo ""

echo "Global stats (federation query):"
echo "  curl http://\$(minikube ip):30080/api/v1/balance/sharded/stats/global"
echo ""

echo "Shard health:"
echo "  curl http://\$(minikube ip):30080/api/v1/balance/sharded/health"
echo ""