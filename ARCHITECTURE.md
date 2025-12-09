# Ledger Platform Architecture

## Overview

Production-grade event-driven payment platform with:
- **Write-side**: PostgreSQL append-only ledger
- **Read-side**: CockroachDB distributed projections
- **CDC Pipeline**: Apache Flink with exactly-once guarantees
- **Service Mesh**: Envoy for resilience and observability
- **Distributed Tracing**: Jaeger
- **Idempotency**: Redis-backed deduplication

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                         Client Layer                            │
└───────────────────────┬─────────────────────────────────────────┘
                        │
┌───────────────────────▼─────────────────────────────────────────┐
│                    Envoy Gateway (Edge)                         │
│  - External rate limiting (IP-based)                            │
│  - Request validation & early reject                            │
│  - Timeouts: 600ms total                                        │
│  - Retry: GET only, no retry for POST                           │
│  - Distributed tracing injection                                │
└───────────────────────┬─────────────────────────────────────────┘
                        │
        ┌───────────────┼───────────────┐
        │               │               │
┌───────▼────────┐ ┌───▼──────────┐ ┌─▼────────────────┐
│  Payments API  │ │ Ledger Svc   │ │ Balance Proj.    │
│  (Commands)    │ │ (Journal)    │ │ (Queries)        │
└───────┬────────┘ └───┬──────────┘ └─┬────────────────┘
        │              │               │
┌───────▼────────────────▼───────────────────────────────┐
│              Envoy Sidecar (per service)               │
│  - Circuit Breaker (main resilience)                   │
│  - Outlier Detection (pod isolation)                   │
│  - Retry logic (idempotent only)                       │
│  - Connection pooling                                  │
│  - Timeouts: 400ms inter-service                       │
└───────┬────────────────┬───────────────┬───────────────┘
        │                │               │
┌───────▼────────┐ ┌─────▼──────┐ ┌─────▼──────┐
│ Redis          │ │ PostgreSQL │ │ Kafka      │
│ (Idempotency)  │ │ (Write)    │ │ (Events)   │
└────────────────┘ └─────┬──────┘ └────────────┘
                         │
                    ┌────▼────┐
                    │   WAL   │
                    └────┬────┘
                         │
                ┌────────▼────────┐
                │  Flink CDC      │
                │  - Exactly-once │
                │  - Ordering     │
                │  - Transform    │
                └────────┬────────┘
                         │
                ┌────────▼────────┐
                │  CockroachDB    │
                │  (Read-side)    │
                │  - Distributed  │
                │  - Low latency  │
                └─────────────────┘
```

## Data Flow

### Write Path (Command)

1. **Client** → Envoy Gateway (with X-Idempotency-Key header)
2. **Envoy Gateway** → Rate limit check → Payments API
3. **Payments API**:
   - Check Redis for idempotency key
   - If found: return cached response
   - If not: acquire lock, process request
4. **Payments API** → Publish event to Kafka
5. **Ledger Service** consumes event → Write to PostgreSQL
6. **Payments API** caches result in Redis → Release lock

### Read Path (Query)

1. **Client** → Envoy Gateway
2. **Envoy Gateway** → Balance Projection Service
3. **Balance Projection** → Query CockroachDB
4. Return denormalized balance (fast!)

### CDC Pipeline (Background)

1. **PostgreSQL WAL** → Flink CDC Source
2. **Flink** processes events:
   - Deserialize ledger entries
   - Key by account_id
   - Aggregate balances (stateful)
   - Exactly-once guarantees
3. **Flink** → Write to CockroachDB
4. **CockroachDB** has updated read projections

## Resilience Layers

### Layer 1: Envoy Gateway (External)

```yaml
Mechanisms:
  - External rate limit: 1000 req/s per IP
  - Timeouts: 600ms total
  - Retry: GET only (2 retries, 100ms per-try)
  - NO circuit breaker (would cut entire service)
```

### Layer 2: Envoy Sidecar (Inter-service)

```yaml
Mechanisms:
  - Circuit Breaker:
      max_connections: 100
      max_pending_requests: 100
      max_requests: 1000
  - Outlier Detection:
      consecutive_5xx: 3
      ejection_time: 30s
  - Retries:
      num_retries: 3
      per_try_timeout: 100ms
  - Timeouts: 400ms upstream
```

### Layer 3: Application (Resilience4j)

```yaml
Mechanisms:
  - Bulkhead (thread pool isolation)
  - Fallback (business logic)
  - Business timeouts (200-600ms)
  - NO retry (handled by sidecar)
  - NO circuit breaker (handled by sidecar)
```

### Layer 4: Database

```yaml
PostgreSQL:
  - SERIALIZABLE isolation
  - Idempotency keys (unique constraint)

CockroachDB:
  - Distributed consensus
  - Auto-sharding
  - Multi-region replication
```

## Timeout Cascade

```
Component              Timeout    Purpose
─────────────────────────────────────────────────
Envoy Gateway          600ms      Total request timeout
Envoy Sidecar          400ms      Inter-service timeout
Envoy per-try          100ms      Single retry attempt
Application            200ms      Business logic
PostgreSQL             100ms      Database query

Formula:
  Gateway = (Sidecar × retries) + buffer
  600ms = (400ms × 1) + 200ms buffer
```

## Idempotency Strategy

### Flow

```
1. Client sends X-Idempotency-Key: <UUID>
2. Envoy Gateway forwards to Payments API
3. Payments API:
   a. Check Redis cache
   b. If HIT → return cached response (fast path)
   c. If MISS → acquire lock in Redis
   d. Process request
   e. Cache result with 24h TTL
   f. Release lock
```

### Implementation

```java
// Check cache
Optional<PaymentResponse> cached =
    idempotencyService.getCachedResult(idempotencyKey, PaymentResponse.class);

if (cached.isPresent()) {
    return cached.get(); // Fast path: return immediately
}

// Acquire lock to prevent concurrent processing
if (!idempotencyService.tryAcquireLock(idempotencyKey)) {
    // Another request is processing, wait and retry
    Thread.sleep(100);
    return getCachedResult(idempotencyKey); // Should be ready now
}

try {
    // Process request
    PaymentResponse response = processPayment(request);

    // Cache result
    idempotencyService.cacheResult(idempotencyKey, response);

    return response;
} finally {
    idempotencyService.releaseLock(idempotencyKey);
}
```

## Flink CDC Pipeline

### Guarantees

- **Exactly-once semantics**: No duplicate or lost events
- **Event-time ordering**: Per account_id
- **Fault tolerance**: Automatic recovery via checkpoints
- **Scalability**: Horizontal scaling with TaskManagers

### Configuration

```yaml
Checkpointing:
  interval: 60s
  mode: EXACTLY_ONCE
  timeout: 10min
  storage: file:///opt/flink/checkpoints

State Backend:
  type: RocksDB
  incremental: true

Restart Strategy:
  type: fixed-delay
  attempts: 10
  delay: 30s
```

### Processing Logic

```java
// 1. Read from PostgreSQL CDC
DataStream<LedgerEntry> entries = env
    .addSource(PostgreSQLCDCSource)
    .filter(entry -> entry != null);

// 2. Key by account and aggregate
DataStream<AccountBalance> balances = entries
    .keyBy(LedgerEntry::getAccountId)
    .process(new BalanceAggregator());  // Stateful!

// 3. Sink to CockroachDB
balances.addSink(
    JdbcSink.sink(
        "INSERT INTO account_balances ... ON CONFLICT UPDATE",
        statementBuilder,
        JdbcExecutionOptions.builder()
            .withBatchSize(1000)
            .withBatchIntervalMs(200)
            .build()
    )
);
```

## Read-After-Write Consistency

### Problem

CDC pipeline has 120-400ms latency. Client writes to PostgreSQL, then immediately reads from CockroachDB → stale data!

### Solution: Version Tracking

```java
// Write returns version
@PostMapping("/payments")
public ResponseEntity<PaymentResponse> createPayment(@RequestBody PaymentRequest req) {
    var result = paymentService.create(req);
    return ResponseEntity.ok()
        .header("X-Ledger-Version", result.getVersion().toString())
        .body(result);
}

// Read checks version
@GetMapping("/balance/{accountId}")
public BalanceResponse getBalance(
    @PathVariable UUID accountId,
    @RequestHeader(required = false) Long minVersion
) {
    var balance = crdbRepository.findBalance(accountId);

    if (minVersion != null && balance.getVersion() < minVersion) {
        // CRDB is behind, fallback to PostgreSQL
        return pgRepository.computeBalance(accountId);
    }

    return balance;
}
```

## Distributed Tracing

### Trace Context Propagation

```
Client Request
  ↓ (X-Request-ID, X-B3-TraceId)
Envoy Gateway
  ↓ (propagate headers)
Payments API
  ↓ (add spans)
Kafka Event
  ↓ (headers in event)
Ledger Service
  ↓ (continue trace)
PostgreSQL
  ↓
Flink CDC (new trace)
  ↓
CockroachDB
```

### Jaeger UI

View entire request flow:
- Request → Gateway → API → Kafka → Ledger → DB
- Latency breakdown per component
- Error traces
- Service dependencies

## Monitoring & Alerts

### SLOs

```yaml
Availability: 99.9% (43 min downtime/month)
Latency:
  p50: < 100ms
  p95: < 300ms
  p99: < 800ms
Error Rate: < 0.1%
```

### Key Metrics

```
# Application
payment_requests_total{status="success|failure"}
payment_duration_seconds{quantile}
ledger_entries_total
balance_queries_total

# Envoy
envoy_cluster_upstream_rq_total
envoy_cluster_upstream_rq_time
envoy_circuit_breakers_default_rq_open

# Flink
flink_taskmanager_job_task_numRecordsIn
flink_taskmanager_job_task_numRecordsOut
flink_jobmanager_job_uptime

# Infrastructure
crdb_sql_query_count
crdb_sql_distsql_queries_active
redis_connected_clients
```

### Alerts

```yaml
- alert: HighErrorRate
  expr: rate(payment_requests_total{status="failure"}[5m]) > 0.01

- alert: HighLatency
  expr: histogram_quantile(0.95, payment_duration_seconds) > 0.5

- alert: CircuitBreakerOpen
  expr: envoy_circuit_breakers_default_rq_open > 0

- alert: FlinkJobDown
  expr: flink_jobmanager_job_uptime == 0
```

## Deployment

### Prerequisites

```bash
# Start minikube
minikube start --cpus=4 --memory=8192

# Enable addons
minikube addons enable metrics-server
```

### Deploy Full Stack

```bash
# Build and deploy everything
chmod +x deploy-full-stack.sh
./deploy-full-stack.sh
```

### Access Services

```bash
MINIKUBE_IP=$(minikube ip)

# API
curl http://$MINIKUBE_IP:30080/api/v1/payments

# Jaeger
open http://$MINIKUBE_IP:30686

# Flink UI
open http://$MINIKUBE_IP:30081

# Grafana
open http://$MINIKUBE_IP:31126
```

## Testing

### Create Payment

```bash
curl -X POST http://$(minikube ip):30080/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-Idempotency-Key: '$(uuidgen) \
  -d '{
    "sourceAccountId": "123e4567-e89b-12d3-a456-426614174000",
    "destinationAccountId": "123e4567-e89b-12d3-a456-426614174001",
    "amount": 100.00,
    "currency": "USD"
  }'
```

### Query Balance

```bash
curl http://$(minikube ip):30080/api/v1/balance/123e4567-e89b-12d3-a456-426614174000
```

### Verify CDC Pipeline

```bash
# Check Flink job status
kubectl get pods -n ledger-platform -l component=jobmanager

# View Flink logs
kubectl logs -n ledger-platform -l component=taskmanager -f

# Query CockroachDB directly
kubectl exec -it cockroachdb-0 -n ledger-platform -- \
  ./cockroach sql --insecure --execute="SELECT * FROM ledger_read.account_balances LIMIT 10;"
```

## Trade-offs & Design Decisions

### Why PostgreSQL for writes?

✅ **Pros:**
- Excellent append-only performance
- SERIALIZABLE isolation for correctness
- Simple WAL-based CDC
- Battle-tested reliability

❌ **Cons:**
- Single-node write bottleneck
- No built-in horizontal scaling

**Decision**: Ledger writes are sequential by nature. PostgreSQL handles 10K+ TPS easily. If scaling needed, shard by account_id.

### Why CockroachDB for reads?

✅ **Pros:**
- Horizontal scaling for read-heavy workload
- Multi-region low latency
- SQL compatibility

❌ **Cons:**
- Higher cost
- Eventual consistency with PG
- Operational complexity

**Decision**: Balance queries are 10x more frequent than writes. CRDB's distributed reads justify the complexity.

### Why Flink instead of simple Debezium?

✅ **Pros:**
- Exactly-once guarantees (critical for ledger)
- Stateful aggregations (compute balances on-the-fly)
- Event-time ordering per account
- Horizontal scaling

❌ **Cons:**
- Operational complexity
- Resource overhead

**Decision**: Ledger correctness requires exactly-once. Flink's stateful processing enables real-time balance aggregation.

### Why Envoy instead of Resilience4j for circuit breaker?

✅ **Pros:**
- Single source of truth (no split-brain)
- Language-agnostic (works for any service)
- Network-level visibility (outlier detection)
- No code changes needed

❌ **Cons:**
- Additional infrastructure
- Learning curve

**Decision**: Centralized circuit breaking prevents cascading failures better than application-level. Envoy sees actual network failures, not just HTTP errors.

## Future Enhancements

1. **Multi-region CRDB**: Deploy across US, EU, APAC for global low latency
2. **Canary deployments**: Gradual rollouts with automatic rollback
3. **Cost optimization**: Reserved instances, autoscaling
4. **Advanced analytics**: Flink streaming aggregations for real-time insights
5. **Chaos engineering**: Automated failure injection testing
6. **Service mesh**: Full Istio deployment for all inter-service communication

## References

- [Envoy Circuit Breaking](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/circuit_breaking)
- [Flink CDC](https://ververica.github.io/flink-cdc-connectors/)
- [CockroachDB Best Practices](https://www.cockroachlabs.com/docs/stable/performance-best-practices-overview.html)
- [Idempotency Keys](https://stripe.com/docs/api/idempotent_requests)