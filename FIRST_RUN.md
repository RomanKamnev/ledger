# 🎯 First Run Instructions

## Prerequisites Check

Before starting, ensure you have:

```bash
# Check Docker
docker --version
# Required: Docker version 20.10+

# Check Docker Compose
docker-compose --version
# Required: Docker Compose version 2.0+

# Check available disk space
df -h
# Required: At least 10GB free space

# Check available memory
free -h
# Required: At least 8GB RAM
```

## Step-by-Step First Run

### 1️⃣ Start Infrastructure (5 minutes)

```bash
# Start all services in detached mode
docker-compose up -d

# Verify all services are running
docker-compose ps
```

Expected output:
```
NAME                    STATUS
ledger-postgres         Up (healthy)
ledger-zookeeper        Up (healthy)
ledger-kafka            Up (healthy)
ledger-debezium         Up (healthy)
ledger-kafka-ui         Up
ledger-prometheus       Up
ledger-grafana          Up
```

### 2️⃣ Wait for Services (1-2 minutes)

```bash
# Watch Kafka logs until "started (kafka.server.KafkaServer)" appears
docker-compose logs -f kafka

# Press Ctrl+C when ready
```

Alternative: Use the healthcheck script
```bash
# Create healthcheck script
cat > check-health.sh << 'HEALTH'
#!/bin/bash
echo "Checking Kafka..."
until docker exec ledger-kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; do
  echo "Waiting for Kafka..."
  sleep 5
done
echo "✅ Kafka is ready!"

echo "Checking PostgreSQL..."
until docker exec ledger-postgres pg_isready -U ledger_user > /dev/null 2>&1; do
  echo "Waiting for PostgreSQL..."
  sleep 5
done
echo "✅ PostgreSQL is ready!"

echo "Checking Debezium..."
until curl -s http://localhost:8083/ > /dev/null; do
  echo "Waiting for Debezium Connect..."
  sleep 5
done
echo "✅ Debezium is ready!"

echo "🎉 All services are ready!"
HEALTH

chmod +x check-health.sh
./check-health.sh
```

### 3️⃣ Register Debezium Connector (30 seconds)

```bash
# Make script executable
chmod +x debezium/register-connector.sh

# Register the connector
./debezium/register-connector.sh

# Verify connector is running
curl http://localhost:8083/connectors/ledger-journal-connector/status | jq
```

Expected status: `"state": "RUNNING"`

### 4️⃣ Verify Database Schema (1 minute)

```bash
# Connect to PostgreSQL
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db

# Inside psql, run:
\dt

# Expected tables:
#  ledger_journal
#  idempotency_store
#  account_balances
#  saga_state
#  compensation_log

# Check publication for CDC
SELECT * FROM pg_publication;

# Exit psql
\q
```

### 5️⃣ Send First Transfer (1 minute)

```bash
# Send test transfer
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "first_transfer_001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "My first transfer!"
  }'
```

Expected response:
```json
{
  "transaction_id": "f47ac10b-...",
  "idempotency_key": "first_transfer_001",
  "status": "ACCEPTED",
  "message": "Transfer command accepted"
}
```

### 6️⃣ Verify Results (2 minutes)

**Check Journal:**
```bash
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT offset, transaction_id, account_id, entry_type, amount FROM ledger_journal ORDER BY offset DESC LIMIT 4;"
```

Expected: 2 entries (DEBIT ACC001, CREDIT ACC002)

**Check Balances (wait ~5 seconds for CDC):**
```bash
sleep 5
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT * FROM account_balances WHERE account_id IN ('ACC001', 'ACC002');"
```

Expected:
- ACC001: balance decreased by 100.00
- ACC002: balance increased by 100.00

**Check CDC Events in Kafka:**
```bash
# Open Kafka UI
open http://localhost:8080
# Or: xdg-open http://localhost:8080 (Linux)
# Or: start http://localhost:8080 (Windows)

# Navigate to:
# Topics → ledger.public.ledger_journal → Messages
```

### 7️⃣ Test Idempotency (1 minute)

```bash
# Send EXACT same request again
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "first_transfer_001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "My first transfer!"
  }'
```

**Verify NO duplicate entries:**
```bash
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT COUNT(*) FROM ledger_journal WHERE idempotency_key = 'first_transfer_001';"
```

Expected: COUNT = 2 (not 4!) ✅

### 8️⃣ Explore Monitoring (2 minutes)

**Prometheus:**
```bash
open http://localhost:9090

# Try queries:
# - ledger_journal_entries_total
# - ledger_idempotency_hits_total
```

**Grafana:**
```bash
open http://localhost:3000
# Login: admin / admin

# Add Prometheus data source (already configured)
# Create dashboard or import existing
```

**Kafka UI:**
```bash
open http://localhost:8080

# Explore:
# - Topics
# - Consumer Groups
# - Brokers
```

## 🎉 Success Checklist

- [ ] All Docker containers running
- [ ] Debezium connector status: RUNNING
- [ ] Database tables created
- [ ] First transfer successful
- [ ] Journal entries created (2 entries)
- [ ] Balances updated via CDC
- [ ] Idempotency test passed (no duplicates)
- [ ] Kafka UI accessible
- [ ] Prometheus accessible
- [ ] Grafana accessible

## 🐛 Troubleshooting

### Issue: Port Already in Use

```bash
# Find process using port 8081
lsof -i :8081

# Kill process
kill -9 <PID>

# Or change port in docker-compose.yml
```

### Issue: Debezium Connector Failed

```bash
# Check logs
docker-compose logs debezium

# Common fix: Delete and recreate connector
curl -X DELETE http://localhost:8083/connectors/ledger-journal-connector
./debezium/register-connector.sh
```

### Issue: No CDC Events

```bash
# Verify publication
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT * FROM pg_publication_tables WHERE pubname = 'ledger_publication';"

# Check replication slot
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT * FROM pg_replication_slots;"

# Restart Debezium
docker-compose restart debezium
```

### Issue: Out of Memory

```bash
# Check Docker resources
docker stats

# Increase Docker memory limit in Docker Desktop:
# Settings → Resources → Memory → Increase to 8GB
```

## 🧹 Clean Restart

If something goes wrong, start fresh:

```bash
# Stop all services
docker-compose down

# Remove volumes (⚠️ deletes all data)
docker-compose down -v

# Remove images (optional)
docker-compose down --rmi all

# Start fresh
docker-compose up -d
```

## 📚 What's Next?

1. **Read Architecture**: `cat architecture/ARCHITECTURE.md`
2. **Try Examples**: See `examples/api-examples.http`
3. **Run Tests**: `cd ledger-service && mvn test`
4. **Load Testing**: Send 100 parallel requests
5. **Compensation Flow**: See `examples/compensation-example.md`

## 🎓 Learning Path

1. ✅ **Day 1**: Get it running (this guide)
2. ⏭️ **Day 2**: Understand architecture
3. ⏭️ **Day 3**: Read the code
4. ⏭️ **Day 4**: Run tests and load tests
5. ⏭️ **Day 5**: Implement new features

---

**🚀 Ready to explore! Happy learning!**
