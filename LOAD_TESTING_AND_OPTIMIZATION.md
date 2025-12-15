# Load Testing & LLM-Driven Optimization Guide

This guide explains how to use the integrated load testing and metrics collection system to optimize JVM, connection pools, timeouts, and resilience patterns using LLM analysis.

## Overview

The system provides:
1. **Comprehensive Load Tests** - Spike, Stress, Load, and Idempotency tests
2. **Automated Metrics Collection** - Prometheus metrics formatted for LLM analysis
3. **Integrated Workflow** - Single command to run tests and collect metrics
4. **LLM-Ready Reports** - Text-formatted reports optimized for Claude/GPT analysis

## Quick Start

### 1. Run Quick Analysis (Recommended for first time)

```bash
./run-load-test-with-metrics.sh quick
```

This runs Spike and Stress tests (takes ~15 minutes) and generates a complete report for LLM analysis.

### 2. Send Report to LLM

```bash
cat metrics-reports/llm_analysis_YYYYMMDD_HHMMSS.txt | xclip -selection clipboard
```

Then paste into Claude/GPT with this prompt:
```
Analyze these performance metrics and provide specific optimization
recommendations for JVM heap size, GC tuning, HikariCP connection pool
configuration, HTTP timeouts, and Resilience4j circuit breaker/bulkhead
settings. Provide concrete values ready to use in configuration files.
```

### 3. Apply Recommendations

Update configurations based on LLM recommendations:
- **JVM settings**: `balance-projection/Dockerfile` (ENTRYPOINT JVM args)
- **HikariCP pool**: `balance-projection/src/main/resources/application.yml`
- **Timeouts**: `application.yml` (spring.datasource.hikari)
- **Resilience4j**: Add resilience4j configuration to `application.yml`

### 4. Rebuild and Redeploy

```bash
# Rebuild JAR
mvn clean package -pl balance-projection -am -DskipTests

# Rebuild Docker image
docker build -t balance-projection:latest \
  -f balance-projection/Dockerfile \
  balance-projection/

# Restart pods
kubectl delete pods -n ledger-platform -l app=balance-projection

# Wait for readiness
kubectl wait --for=condition=ready pod \
  -l app=balance-projection \
  -n ledger-platform \
  --timeout=120s
```

### 5. Re-test and Compare

```bash
# Run same test again
./run-load-test-with-metrics.sh quick

# Compare before/after metrics
diff metrics-reports/llm_analysis_BEFORE.txt \
     metrics-reports/llm_analysis_AFTER.txt
```

## Available Commands

### Load Test Execution

```bash
# Run individual tests
./run-load-tests.sh spike         # Sudden traffic bursts
./run-load-tests.sh stress        # Gradual load increase
./run-load-tests.sh load          # Sustained load
./run-load-tests.sh idempotency   # Concurrent duplicates
./run-load-tests.sh all           # All tests
```

### Metrics Collection

```bash
# Collect metrics for last 5 minutes
./collect-metrics-for-llm.sh 5m

# Collect metrics for last 15 minutes
./collect-metrics-for-llm.sh 15m

# Collect metrics for last hour
./collect-metrics-for-llm.sh 1h
```

### Integrated Test + Metrics

```bash
# Quick analysis (spike + stress)
./run-load-test-with-metrics.sh quick

# Single test with metrics
./run-load-test-with-metrics.sh spike

# Full test suite
./run-load-test-with-metrics.sh all
```

## Load Test Descriptions

### Spike Test (3 minutes)
**Purpose**: Test system behavior under sudden traffic bursts

**What it tests**:
- Circuit breaker activation under sudden failures
- Connection pool exhaustion and recovery
- GC behavior under memory pressure spikes
- Bulkhead isolation (if configured)

**Load pattern**:
- Baseline: 10 req/sec for 30s
- Spike 1: 500 concurrent users instantly
- Recovery: 20 req/sec for 30s
- Spike 2: 300 concurrent users
- Concurrent burst: 50 users × 10 requests

**Key metrics to watch**:
- Connection pool pending count
- GC pause times during spike
- HTTP error rate (429, 503)
- p95/p99 latency during recovery

---

### Stress Test (12 minutes)
**Purpose**: Find maximum sustainable throughput and breaking points

**What it tests**:
- Maximum RPS before degradation
- Optimal connection pool size
- GC behavior under sustained high load
- When timeouts start occurring
- Memory allocation breaking point

**Load pattern**:
- Phase 1: 10 req/sec baseline (1 min)
- Phase 2: Ramp to 50 req/sec (3 min total)
- Phase 3: Ramp to 100 req/sec (6 min total)
- Phase 4: Ramp to 200 req/sec (9 min total)
- Phase 5: Ramp to 400 req/sec (11 min total) - expect failures
- Phase 6: Cool down to 50 req/sec

**Workload mix**:
- 70% transfers (write-heavy)
- 20% balance queries (read)
- 10% metrics queries

**Key metrics to watch**:
- Request rate when errors start
- Connection pool utilization at each phase
- GC pause frequency and duration
- Heap utilization trend
- p95/p99 latency degradation point

---

### Load Test (2 minutes)
**Purpose**: Standard baseline load test

**What it tests**:
- Normal operation performance
- Steady-state metrics

**Load pattern**:
- Ramp: 100 users over 30s
- Sustained: 50 req/sec for 60s
- Ramp: 200 users over 30s

**Assertions**:
- Max response time < 5s
- Success rate > 95%

---

### Idempotency Test (3 minutes)
**Purpose**: Test concurrent requests with same idempotency key

**What it tests**:
- Database connection pool under lock contention
- Idempotency guarantees under race conditions
- Lock wait times and deadlock detection
- Transaction isolation correctness

**Test scenarios**:
1. **Sequential duplicates**: 50 users sending duplicate requests
2. **Delayed retries**: Client retry simulation with 200-500ms delay
3. **High contention**: 100 users × 5 retries on same keys
4. **Race condition**: 100 requests with identical idempotency key simultaneously

**Key metrics to watch**:
- Connection pool wait times
- HTTP 409 Conflict responses (expected)
- Lock contention in database
- No deadlocks should occur
- Response time distribution under contention

## Metrics Collected

The system collects the following metrics for LLM analysis:

### 1. JVM Memory Metrics
- Heap used/max/committed
- Heap utilization percentage
- Non-heap memory usage

### 2. Garbage Collection Metrics
- GC pause time (max, avg)
- GC rate (pauses per second)
- Memory allocation rate
- Memory promotion rate

### 3. Thread Metrics
- Live threads
- Daemon threads
- Peak threads

### 4. HTTP Request Metrics
- Request rate (req/sec)
- Latency percentiles (p50, p95, p99, max)
- Error rate and percentage

### 5. Database Connection Pool Metrics
- Active/idle/pending connections
- Total connections vs max pool size
- Pool utilization percentage
- Connection wait times (max, avg)
- Connection timeouts

### 6. CPU Metrics
- System CPU usage
- Process CPU usage

### 7. Kafka Consumer Metrics
- Consumer lag
- Max lag

### 8. Resilience4j Metrics (if configured)
- Circuit breaker state and failure rate
- Bulkhead utilization
- Rate limiter permits
- Retry attempts

## Configuration Files to Update

Based on LLM recommendations, update these files:

### JVM Configuration
**File**: `balance-projection/Dockerfile`

```dockerfile
ENTRYPOINT ["java", \
    "-Xms512m", \                          # Initial heap (LLM may recommend change)
    "-Xmx1024m", \                         # Max heap (LLM may recommend change)
    "-XX:+UseG1GC", \                      # GC algorithm
    "-XX:MaxGCPauseMillis=200", \          # Add if recommended
    "-XX:G1HeapRegionSize=4m", \           # Add if recommended
    "-XX:InitiatingHeapOccupancyPercent=45", \  # Add if recommended
    # ... other args
]
```

### HikariCP Configuration
**File**: `balance-projection/src/main/resources/application.yml`

```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 10              # Update based on LLM recommendation
      minimum-idle: 10                   # Update based on LLM recommendation
      connection-timeout: 30000          # Update based on LLM recommendation
      idle-timeout: 600000               # Update if recommended
      max-lifetime: 1800000              # Update if recommended
      leak-detection-threshold: 60000    # Add if recommended
```

### Resilience4j Configuration
**File**: `balance-projection/src/main/resources/application.yml`

Add if LLM recommends:

```yaml
resilience4j:
  circuitbreaker:
    instances:
      payment-service:
        failure-rate-threshold: 50       # % threshold to open circuit
        slow-call-rate-threshold: 50     # % slow calls to open
        slow-call-duration-threshold: 2s
        wait-duration-in-open-state: 10s
        permitted-number-of-calls-in-half-open-state: 5
        sliding-window-size: 100
        minimum-number-of-calls: 10

  bulkhead:
    instances:
      payment-service:
        max-concurrent-calls: 25         # Update based on recommendation
        max-wait-duration: 1s

  ratelimiter:
    instances:
      payment-service:
        limit-for-period: 100            # Requests per period
        limit-refresh-period: 1s
        timeout-duration: 0s

  retry:
    instances:
      payment-service:
        max-attempts: 3
        wait-duration: 100ms
```

### HTTP Client Timeouts
**File**: `balance-projection/src/main/resources/application.yml`

```yaml
spring:
  http:
    client:
      connect-timeout: 5000              # Based on p95 latency + buffer
      read-timeout: 10000                # Based on p99 latency + buffer
```

## Interpreting Results

### Good Performance Indicators
- ✅ Heap utilization < 80%
- ✅ GC pause time < 200ms
- ✅ Connection pool utilization 50-70%
- ✅ Connection wait time < 10ms
- ✅ p95 latency < 500ms
- ✅ p99 latency < 1000ms
- ✅ Error rate < 1%

### Warning Signs
- ⚠️ Heap utilization > 80% → Increase -Xmx
- ⚠️ GC pause time > 500ms → Tune GC or increase heap
- ⚠️ Connection pool utilization > 90% → Increase maximumPoolSize
- ⚠️ Connection pending > 0 → Pool exhaustion, increase size
- ⚠️ p99 latency > 2s → Check for slow queries or increase timeouts
- ⚠️ Memory promotion rate high → Tune -XX:MaxTenuringThreshold

### Critical Issues
- 🔴 Heap utilization > 95% → Imminent OOM
- 🔴 GC pause time > 1s → Severe GC pressure
- 🔴 Connection timeouts > 0 → Pool size too small
- 🔴 Error rate > 10% → System overload or misconfiguration
- 🔴 p95 latency > 5s → Severe performance degradation

## Example LLM Conversation

### Prompt Template

```
I ran load tests on my Spring Boot payment platform and collected these metrics.
The system uses:
- Spring Boot 3.x
- PostgreSQL + CockroachDB
- Kafka for events
- HikariCP connection pooling
- G1GC garbage collector

Current configuration:
- JVM: -Xms512m -Xmx1024m -XX:+UseG1GC
- HikariCP: maximumPoolSize=10, minimumIdle=10, connectionTimeout=30s
- No circuit breaker or bulkhead configured

Load tests run:
- Spike test: 500 concurrent users instantly
- Stress test: Gradual ramp to 400 req/sec

[Paste metrics report here]

Please analyze and provide SPECIFIC configuration values for:
1. JVM heap size and G1GC parameters
2. HikariCP pool sizing
3. HTTP timeouts
4. Should I add circuit breaker/bulkhead? If yes, what settings?

Format recommendations as ready-to-use configuration snippets.
```

### Expected LLM Response Format

The LLM should provide:
1. Analysis of bottlenecks
2. Specific configuration values
3. Reasoning for each recommendation
4. Before/after comparison expectations

## Troubleshooting

### Prometheus not accessible
```bash
# Check if Prometheus pod is running
kubectl get pods -n ledger-platform | grep prometheus

# Get Prometheus service URL
minikube service prometheus -n ledger-platform --url
```

### Services not running
```bash
# Check all services
kubectl get pods -n ledger-platform

# Start with docker-compose
docker-compose up -d

# Check payment-api health
curl http://localhost:8081/actuator/health
```

### Load test fails
```bash
# Check if Gatling simulations compiled
cd load-tests
mvn clean compile

# Run with debug
mvn gatling:test -Dgatling.simulationClass=simulations.SpikeTest -X
```

### Metrics missing
```bash
# Check Prometheus targets
curl http://$(minikube ip):30114/api/v1/targets

# Check balance-projection metrics endpoint
curl http://localhost:8084/actuator/prometheus | grep jvm_memory
```

## Advanced Usage

### Custom Metrics Collection Window

```bash
# Collect during specific time window
./collect-metrics-for-llm.sh 30m  # Last 30 minutes
```

### Compare Multiple Test Runs

```bash
# Run baseline
./run-load-test-with-metrics.sh quick
cp metrics-reports/llm_analysis_*.txt baseline.txt

# Apply optimizations
# ... update configs ...

# Run comparison
./run-load-test-with-metrics.sh quick
cp metrics-reports/llm_analysis_*.txt optimized.txt

# Compare
diff -u baseline.txt optimized.txt
```

### Monitor During Load Test

```bash
# Terminal 1: Run load test
./run-load-test-with-metrics.sh spike

# Terminal 2: Watch pods
kubectl get pods -n ledger-platform --watch

# Terminal 3: Watch Grafana
# Open http://$(minikube ip):31126
```

## Best Practices

1. **Always collect baseline** before making changes
2. **Run quick test first** (spike + stress) before full suite
3. **Wait 5-10 minutes** between tests for system to stabilize
4. **Compare reports** before/after changes to measure improvement
5. **Apply changes incrementally** - don't change everything at once
6. **Re-test after each change** to verify improvement
7. **Save successful configs** - version control your optimizations

## Next Steps

After optimization:
1. Run production-like load (if you have production traffic patterns)
2. Set up alerting based on optimal thresholds found
3. Create runbooks for incident response
4. Schedule regular load testing (weekly/monthly)
5. Monitor real production metrics vs load test predictions