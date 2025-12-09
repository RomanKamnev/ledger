# Quick Start Guide - Full Stack

## Prerequisites

```bash
# Required tools
- Docker Desktop
- minikube
- kubectl
- Maven 3.8+
- Java 17

# Start minikube
minikube start --cpus=4 --memory=8192 --driver=docker
minikube addons enable metrics-server
```

## One-Command Deployment

```bash
# Deploy entire stack (PostgreSQL, CRDB, Flink, Envoy, Jaeger, Redis, Services)
chmod +x deploy-full-stack.sh
./deploy-full-stack.sh
```

This script will:
1. Build all Maven projects
2. Create Docker images
3. Deploy infrastructure (PG, CRDB, Redis, Kafka)
4. Deploy observability (Jaeger, Prometheus, Grafana)
5. Deploy Envoy mesh
6. Deploy microservices
7. Deploy Flink CDC pipeline
8. Display service URLs

## Verify Deployment

```bash
# Check all pods are running
kubectl get pods -n ledger-platform

# Get service URLs
minikube ip
# Note the IP address, let's call it $MINIKUBE_IP
```

## Test the System

### 1. Create Test Accounts

```bash
# You'll need to create accounts first in PostgreSQL
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger_user -d ledger

# In psql:
INSERT INTO accounts (account_id, account_type, currency, status)
VALUES
  ('123e4567-e89b-12d3-a456-426614174000', 'CHECKING', 'USD', 'ACTIVE'),
  ('123e4567-e89b-12d3-a456-426614174001', 'CHECKING', 'USD', 'ACTIVE');

# Exit psql
\q
```

### 2. Create Initial Balances

```bash
MINIKUBE_IP=$(minikube ip)

# Fund account 1 with $1000
curl -X POST http://$MINIKUBE_IP:30080/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-Idempotency-Key: '$(uuidgen) \
  -d '{
    "sourceAccountId": "00000000-0000-0000-0000-000000000000",
    "destinationAccountId": "123e4567-e89b-12d3-a456-426614174000",
    "amount": 1000.00,
    "currency": "USD",
    "description": "Initial deposit"
  }'
```

### 3. Make a Transfer

```bash
# Transfer $100 from account 1 to account 2
IDEMPOTENCY_KEY=$(uuidgen)

curl -X POST http://$MINIKUBE_IP:30080/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H "X-Idempotency-Key: $IDEMPOTENCY_KEY" \
  -d '{
    "sourceAccountId": "123e4567-e89b-12d3-a456-426614174000",
    "destinationAccountId": "123e4567-e89b-12d3-a456-426614174001",
    "amount": 100.00,
    "currency": "USD",
    "description": "Transfer to friend"
  }' | jq .
```

Response includes `X-Ledger-Version` header for consistency tracking.

### 4. Query Balance

```bash
# Query balance (from CockroachDB via Flink CDC)
curl http://$MINIKUBE_IP:30080/api/v1/balance/123e4567-e89b-12d3-a456-426614174000 | jq .

# Expected output:
# {
#   "accountId": "123e4567-e89b-12d3-a456-426614174000",
#   "availableBalance": 900.00,
#   "pendingBalance": 0.00,
#   "reservedBalance": 0.00,
#   "version": 2,
#   "lastUpdatedAt": "2024-01-15T10:30:00Z"
# }
```

### 5. Test Idempotency

```bash
# Retry same request with same idempotency key
# Should return cached response immediately (< 10ms)
curl -X POST http://$MINIKUBE_IP:30080/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H "X-Idempotency-Key: $IDEMPOTENCY_KEY" \
  -d '{
    "sourceAccountId": "123e4567-e89b-12d3-a456-426614174000",
    "destinationAccountId": "123e4567-e89b-12d3-a456-426614174001",
    "amount": 100.00,
    "currency": "USD"
  }' | jq .

# Should return same response as before (no duplicate payment)
```

## Verify CDC Pipeline

### Check Flink Job Status

```bash
# Open Flink UI
open http://$(minikube ip):30081

# Or check via CLI
kubectl logs -n ledger-platform -l component=taskmanager --tail=50
```

### Verify CockroachDB Data

```bash
# Connect to CockroachDB
kubectl exec -it cockroachdb-0 -n ledger-platform -- \
  ./cockroach sql --insecure

# In CockroachDB SQL:
USE ledger_read;

-- Check account balances
SELECT * FROM account_balances;

-- Check CDC offset tracking
SELECT * FROM cdc_offsets;

\q
```

## View Observability

### Distributed Tracing (Jaeger)

```bash
open http://$(minikube ip):30686

# Search for traces:
# - Service: payments-api
# - Operation: POST /api/v1/payments
```

You'll see:
- Request flow: Gateway → API → Kafka → Ledger → PostgreSQL
- Latency breakdown per component
- Any errors or retries

### Metrics (Prometheus)

```bash
open http://$(minikube ip):30114

# Query examples:
# - payment_requests_total
# - payment_duration_seconds
# - envoy_cluster_upstream_rq_total
```

### Dashboards (Grafana)

```bash
open http://$(minikube ip):31126
# Login: admin / admin
```

Import dashboards for:
- Application metrics
- Envoy proxy metrics
- Flink job metrics
- Infrastructure metrics

## Test Resilience Patterns

### Test Circuit Breaker

```bash
# Stop ledger service to trigger circuit breaker
kubectl scale deployment ledger-service -n ledger-platform --replicas=0

# Send requests - should fail fast with circuit open
for i in {1..10}; do
  curl -X POST http://$(minikube ip):30080/api/v1/payments \
    -H 'Content-Type: application/json' \
    -H 'X-Idempotency-Key: '$(uuidgen) \
    -d '{"sourceAccountId":"123e4567-e89b-12d3-a456-426614174000","destinationAccountId":"123e4567-e89b-12d3-a456-426614174001","amount":10}' \
    -w "\nTime: %{time_total}s\n"
done

# Check Envoy circuit breaker metrics
curl http://$(minikube ip):30901/stats/prometheus | grep circuit_breakers

# Restore service
kubectl scale deployment ledger-service -n ledger-platform --replicas=2
```

### Test Rate Limiting

```bash
# Flood with requests
for i in {1..1000}; do
  curl -X GET http://$(minikube ip):30080/api/v1/balance/123e4567-e89b-12d3-a456-426614174000 &
done

# Should see HTTP 429 (Too Many Requests) after threshold
```

### Test Outlier Detection

```bash
# Envoy will automatically eject slow/failing pods
# Monitor in Envoy admin:
curl http://$(minikube ip):30901/clusters | grep ejected
```

## Verify Exactly-Once Processing

```bash
# Check Flink checkpoints
kubectl exec -n ledger-platform deployment/flink-jobmanager -- \
  ls -lh /opt/flink/checkpoints

# View checkpoint details in Flink UI
open http://$(minikube ip):30081/#/job/running
```

## Load Testing

```bash
# Simple load test
for i in {1..100}; do
  curl -X POST http://$(minikube ip):30080/api/v1/payments \
    -H 'Content-Type: application/json' \
    -H 'X-Idempotency-Key: '$(uuidgen) \
    -d '{
      "sourceAccountId": "123e4567-e89b-12d3-a456-426614174000",
      "destinationAccountId": "123e4567-e89b-12d3-a456-426614174001",
      "amount": '$i'.00
    }' &
done

# Monitor latency in Jaeger and Grafana
```

## Troubleshooting

### Pod Not Starting

```bash
# Check pod status
kubectl get pods -n ledger-platform

# View pod logs
kubectl logs -n ledger-platform <pod-name> --tail=100

# Describe pod for events
kubectl describe pod -n ledger-platform <pod-name>
```

### Flink Job Failed

```bash
# Check TaskManager logs
kubectl logs -n ledger-platform -l component=taskmanager

# Check JobManager logs
kubectl logs -n ledger-platform -l component=jobmanager

# View job exceptions in Flink UI
open http://$(minikube ip):30081
```

### CockroachDB Not Initialized

```bash
# Re-run init job
kubectl delete job cockroachdb-init -n ledger-platform
kubectl apply -f k8s/cockroachdb/crdb-statefulset.yaml

# Check initialization status
kubectl logs -n ledger-platform job/cockroachdb-init
```

### Redis Connection Issues

```bash
# Test Redis connectivity
kubectl exec -it deployment/redis -n ledger-platform -- redis-cli ping

# Check Redis logs
kubectl logs -n ledger-platform deployment/redis
```

## Clean Up

```bash
# Delete entire namespace
kubectl delete namespace ledger-platform

# Or use script
./cleanup.sh

# Stop minikube
minikube stop
```

## Next Steps

1. **Read ARCHITECTURE.md** for detailed design decisions
2. **Explore Jaeger** to understand request flows
3. **Check Flink UI** to see CDC processing in action
4. **Monitor Grafana** for real-time metrics
5. **Test failure scenarios** to see resilience patterns in action

## Key URLs

```bash
MINIKUBE_IP=$(minikube ip)

echo "API:          http://$MINIKUBE_IP:30080"
echo "Jaeger:       http://$MINIKUBE_IP:30686"
echo "Flink UI:     http://$MINIKUBE_IP:30081"
echo "Prometheus:   http://$MINIKUBE_IP:30114"
echo "Grafana:      http://$MINIKUBE_IP:31126 (admin/admin)"
echo "Envoy Admin:  http://$MINIKUBE_IP:30901"
```
