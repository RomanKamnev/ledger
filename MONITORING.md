# Monitoring & Profiling Guide

Comprehensive monitoring and profiling system for Ledger Payment Platform with focus on **backpressure detection** and **performance optimization**.

---

## 🎯 Overview

This monitoring stack provides **Level 1 + 2** observability:
- ✅ **Level 1 (CRITICAL)**: Backpressure metrics (Kafka lag, Thread Pool, DB connections, Serialization conflicts)
- ✅ **Level 2 (IMPORTANT)**: Grafana dashboards, Prometheus alerts, JVM profiling

---

## 📊 Architecture

```
Application (ledger-service, payments-api, balance-projection)
    ↓ /actuator/prometheus
Prometheus (scrapes every 15s)
    ↓ PromQL queries
Grafana (visualizes dashboards)
    ↓ Alerts (via Alertmanager - optional)
Notifications (email/Slack/PagerDuty)
```

---

## 🚀 Quick Start

### 1. Start Monitoring Stack

```bash
# Start all services including Prometheus & Grafana
docker-compose up -d

# Verify Prometheus is scraping
curl http://localhost:9090/api/v1/targets

# Verify Grafana is running
curl http://localhost:3000/api/health
```

### 2. Access Dashboards

| Service | URL | Credentials |
|---------|-----|-------------|
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | - |
| Ledger Service | http://localhost:8082/actuator/prometheus | - |
| Payments API | http://localhost:8081/actuator/prometheus | - |

### 3. Import Grafana Dashboard

1. Open Grafana: http://localhost:3000
2. Login: admin / admin
3. Navigate: **Dashboards** → **Import**
4. Upload: `monitoring/grafana-dashboards/ledger-backpressure-dashboard.json`
5. Select datasource: **Prometheus**
6. Click **Import**

---

## 📈 Critical Metrics (Level 1)

### 1. ⚠️ Kafka Consumer Lag

**What it measures**: How many messages consumer is behind producer

**Metric**: `kafka_consumer_fetch_manager_records_lag_max`

**Alert Thresholds**:
- ⚠️ Warning: > 500 messages
- 🚨 Critical: > 1000 messages

**Query**:
```promql
kafka_consumer_fetch_manager_records_lag_max{job="ledger-service"}
```

**Why it matters**: High lag = backpressure not working, consumer can't keep up

**Action if triggered**:
1. Check thread pool queue size
2. Check database connection pool
3. Check serialization conflict rate
4. Consider increasing consumer concurrency (if conflicts allow)

---

### 2. ⚠️ Thread Pool Queue Size (BACKPRESSURE INDICATOR)

**What it measures**: Number of tasks waiting in thread pool queue

**Metric**: `executor_queued_tasks{name="kafka.consumer.executor"}`

**Alert Thresholds**:
- ⚠️ Warning: > 40 tasks (80% full)
- 🚨 Critical: >= 50 tasks (100% full, CallerRunsPolicy active)

**Query**:
```promql
executor_queued_tasks{name="kafka.consumer.executor",application="ledger-service"}
```

**Why it matters**: When queue fills, CallerRunsPolicy slows Kafka polling = backpressure mechanism

**Action if triggered**:
- ✅ **If < 50 tasks**: Normal, backpressure working as designed
- 🚨 **If >= 50 tasks persistently**: Database bottleneck, check DB metrics

---

### 3. ⚠️ HikariCP Connection Pool Utilization

**What it measures**: Percentage of DB connections in use

**Metric**: `hikaricp_connections_utilization`

**Alert Thresholds**:
- ⚠️ Warning: > 70%
- 🚨 Critical: > 90%

**Query**:
```promql
hikaricp_connections_utilization{application="ledger-service"}
```

**Why it matters**: High utilization = database is bottleneck

**Action if triggered**:
1. Check slow queries (enable JDBC logging)
2. Check serialization conflicts (may cause retries)
3. Consider increasing pool size (currently 20)
4. Optimize SQL queries

---

### 4. ⚠️ Serialization Conflict Rate

**What it measures**: How often SERIALIZABLE transactions conflict and retry

**Metric**: `ledger_serialization_conflicts`

**Alert Thresholds**:
- ⚠️ Warning: > 10 conflicts/min
- 🚨 Critical: > 30 conflicts/min

**Query**:
```promql
rate(ledger_serialization_conflicts{application="ledger-service"}[5m]) * 60
```

**Why it matters**: High conflict rate = too much concurrency for SERIALIZABLE isolation

**Action if triggered**:
1. Reduce thread pool concurrency (currently 3-5)
2. Check transaction duration
3. Optimize transaction scope (minimize time in transaction)
4. Consider READ_COMMITTED for non-critical operations (carefully!)

---

## 📉 Business Metrics

### Journal Entry Processing Rate

```promql
rate(ledger_journal_entries_total{application="ledger-service"}[1m])
```

**Expected**: 30-50 entries/sec (with concurrency=3-5)

### Idempotency Hit Rate

```promql
rate(ledger_idempotency_hits_total{application="ledger-service"}[1m])
```

**Expected**: Low (< 1% of total requests)

### Journal Write Latency (p95, p99)

```promql
histogram_quantile(0.95, rate(ledger_journal_write_time_bucket{application="ledger-service"}[5m]))
histogram_quantile(0.99, rate(ledger_journal_write_time_bucket{application="ledger-service"}[5m]))
```

**Expected**:
- p95: < 200ms
- p99: < 500ms

---

## 🔔 Prometheus Alerts

Alerts are defined in `monitoring/prometheus-alerts.yml`

### View Active Alerts

```bash
curl http://localhost:9090/api/v1/alerts
```

### Test Alert (manually trigger)

```bash
# Simulate high Kafka lag by stopping ledger-service
docker-compose stop ledger-service

# Send test transactions to create lag
./test-scripts/load-test.sh

# Wait 5 minutes for alert to fire
curl http://localhost:9090/api/v1/alerts | jq '.data.alerts[] | select(.labels.alertname=="HighKafkaConsumerLag")'

# Restart service
docker-compose start ledger-service
```

### Setup Alertmanager (Optional)

```yaml
# docker-compose.yml
alertmanager:
  image: prom/alertmanager:latest
  ports:
    - "9093:9093"
  volumes:
    - ./monitoring/alertmanager.yml:/etc/alertmanager/alertmanager.yml
```

```yaml
# monitoring/alertmanager.yml
global:
  resolve_timeout: 5m

route:
  receiver: 'slack'

receivers:
  - name: 'slack'
    slack_configs:
      - api_url: 'YOUR_SLACK_WEBHOOK_URL'
        channel: '#alerts'
        title: "{{ range .Alerts }}{{ .Labels.alertname }}{{ end }}"
        text: "{{ range .Alerts }}{{ .Annotations.description }}{{ end }}"
```

---

## 🛠️ JVM Profiling

See detailed guide: [JVM_PROFILING.md](monitoring/JVM_PROFILING.md)

### Quick Commands

```bash
# Find ledger-service PID
PID=$(docker exec ledger-service pgrep java)

# CPU profiling (60s) - inside container
docker exec ledger-service async-profiler/profiler.sh -d 60 -f /tmp/cpu.html $PID

# Heap dump via actuator
curl -X POST http://localhost:8082/actuator/heapdump --output heap-dump.hprof

# Thread dump
curl http://localhost:8082/actuator/threaddump > thread-dump.json
```

---

## 🧪 Testing Monitoring Stack

### 1. Generate Load

```bash
# Run load test to generate metrics
./test-scripts/load-test.sh 1000  # 1000 transactions
```

### 2. Verify Metrics in Prometheus

```bash
# Check if metrics are being scraped
curl -s 'http://localhost:9090/api/v1/query?query=ledger_journal_entries_total' | jq '.data.result[0].value'

# Check Kafka lag
curl -s 'http://localhost:9090/api/v1/query?query=kafka_consumer_fetch_manager_records_lag_max' | jq '.data.result[0].value'

# Check thread pool queue
curl -s 'http://localhost:9090/api/v1/query?query=executor_queued_tasks{name="kafka.consumer.executor"}' | jq '.data.result[0].value'
```

### 3. Trigger Backpressure

```bash
# Stop ledger-service to build up Kafka lag
docker-compose stop ledger-service

# Send 10,000 transactions (will queue in Kafka)
./test-scripts/load-test.sh 10000

# Restart ledger-service and watch backpressure activate
docker-compose start ledger-service

# Monitor in real-time
watch -n 1 'curl -s "http://localhost:9090/api/v1/query?query=executor_queued_tasks{name=\"kafka.consumer.executor\"}" | jq ".data.result[0].value"'
```

Expected behavior:
1. Kafka lag increases (check Grafana dashboard)
2. Consumer starts processing at max rate
3. Thread pool queue fills up (0 → 50)
4. CallerRunsPolicy activates (queue stays at 50)
5. Kafka lag decreases gradually
6. Alert may fire if lag > 1000

---

## 📚 Useful PromQL Queries

### Backpressure Analysis

```promql
# Thread pool queue utilization percentage
(executor_queued_tasks{name="kafka.consumer.executor"} / 50) * 100

# Is backpressure active? (1 = yes, 0 = no)
executor_queued_tasks{name="kafka.consumer.executor"} >= 50

# Consumer processing rate
rate(ledger_journal_entries_total[1m]) / 2  # Divided by 2 (double-entry)
```

### Database Performance

```promql
# DB connection pool utilization
hikaricp_connections_utilization

# Active DB connections
hikaricp_connections_active

# Pending connection requests (should be 0)
hikaricp_connections_pending

# Average transaction duration
rate(ledger_journal_write_time_sum[5m]) / rate(ledger_journal_write_time_count[5m])
```

### JVM Health

```promql
# Heap usage percentage
(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100

# GC time percentage (< 5% is healthy)
rate(jvm_gc_pause_seconds_sum[5m]) * 100

# Thread count
jvm_threads_live_threads
```

### Resilience4j

```promql
# Circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF_OPEN)
resilience4j_circuitbreaker_state

# Rate limiter available permits
resilience4j_ratelimiter_available_permissions

# Bulkhead concurrent calls
resilience4j_bulkhead_available_concurrent_calls
```

---

## 🐛 Troubleshooting

### Problem: No metrics in Prometheus

**Check**:
```bash
# Verify actuator endpoint works
curl http://localhost:8082/actuator/prometheus | grep ledger_journal

# Check Prometheus targets
curl http://localhost:9090/api/v1/targets | jq '.data.activeTargets[] | select(.labels.job=="ledger-service")'

# Check Prometheus logs
docker logs ledger-prometheus
```

### Problem: Grafana shows "No data"

**Check**:
1. Prometheus datasource configured correctly
2. Time range is correct (Grafana default may be too far in past)
3. Metrics exist in Prometheus: `http://localhost:9090/graph`

### Problem: Alerts not firing

**Check**:
```bash
# Verify alert rules loaded
curl http://localhost:9090/api/v1/rules | jq '.data.groups[].rules[] | select(.type=="alerting")'

# Check for alert evaluation errors
docker logs ledger-prometheus | grep -i error
```

---

## 📖 Best Practices

### 1. Regular Monitoring

- Check Grafana dashboard daily
- Review active alerts weekly
- Analyze GC logs monthly

### 2. Baseline Metrics

Record normal operating values:
- Kafka lag: < 100 messages
- Thread pool queue: 0-10 tasks
- DB connections: 5-10 active
- Serialization conflicts: 0-2/min
- JVM heap: 40-60%

### 3. Load Testing

Before production:
```bash
# Test with 10x normal load
./test-scripts/load-test.sh 10000

# Monitor:
# - Kafka lag should recover
# - Backpressure should activate
# - No OOM errors
# - Alerts should fire and clear
```

### 4. Alert Fatigue Prevention

- Set appropriate thresholds (not too sensitive)
- Use `for: 5m` duration to avoid flapping
- Group related alerts
- Add clear action items in alert annotations

---

## 📦 Files Reference

```
monitoring/
├── prometheus.yml                          # Prometheus scrape config
├── prometheus-alerts.yml                   # Alert rules
├── grafana-datasources.yml                 # Grafana datasource config
├── grafana-dashboards/
│   └── ledger-backpressure-dashboard.json  # Main dashboard
├── JVM_PROFILING.md                        # JVM profiling guide
└── README.md                               # This file

ledger-service/src/main/java/com/ledger/journal/config/
└── MetricsConfiguration.java               # Custom metrics beans

ledger-service/src/main/resources/
└── application.yml                         # Metrics configuration
```

---

## 🎓 Learning Resources

- [Prometheus Query Basics](https://prometheus.io/docs/prometheus/latest/querying/basics/)
- [Grafana Dashboard Best Practices](https://grafana.com/docs/grafana/latest/best-practices/)
- [Micrometer Metrics](https://micrometer.io/docs)
- [JVM Profiling with Async-Profiler](https://github.com/jvm-profiling-tools/async-profiler)
- [HikariCP Monitoring](https://github.com/brettwooldridge/HikariCP/wiki/MBean-(JMX)-Monitoring-and-Management)

---

## ✅ Monitoring Checklist

**After deploying monitoring stack:**

- [ ] Prometheus scraping all 3 services (payments-api, ledger-service, balance-projection)
- [ ] Grafana dashboard imported and showing data
- [ ] All 12 alert rules loaded in Prometheus
- [ ] JVM arguments configured for GC logging and heap dumps
- [ ] Baseline metrics documented
- [ ] Load test performed successfully
- [ ] Team trained on dashboard interpretation
- [ ] Alerting destination configured (Slack/email)
- [ ] Runbook created for each alert

---

**For questions or issues, check logs:**
```bash
docker logs ledger-prometheus
docker logs ledger-grafana
docker logs ledger-service | grep -i metric
```