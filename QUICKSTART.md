# 🚀 Quick Start Guide

## 5-Minute Setup

### 1. Start Everything
```bash
docker-compose up -d
```

Wait ~60 seconds for all services to initialize.

### 2. Register Debezium
```bash
./debezium/register-connector.sh
```

### 3. Send a Test Transfer
```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "quick_test_001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 50.00,
    "currency": "USD",
    "description": "Quick test transfer"
  }'
```

### 4. Verify Results

**Check Journal:**
```bash
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT * FROM ledger_journal ORDER BY offset DESC LIMIT 4;"
```

Expected: 2 entries (DEBIT ACC001, CREDIT ACC002)

**Check Balances:**
```bash
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT * FROM account_balances WHERE account_id IN ('ACC001', 'ACC002');"
```

Expected: Balances updated via CDC

**View in Kafka UI:**
```bash
open http://localhost:8080
```
Navigate to: Topics → ledger.public.ledger_journal

### 5. Test Idempotency

Send the exact same request again:
```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "quick_test_001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 50.00,
    "currency": "USD",
    "description": "Quick test transfer"
  }'
```

Result: No duplicate journal entries! ✅

### 6. View Metrics
```bash
# Prometheus
open http://localhost:9090

# Grafana
open http://localhost:3000
# Login: admin / admin
```

---

## Common Commands

```bash
# View logs
docker-compose logs -f ledger-service

# Restart a service
docker-compose restart ledger-service

# Stop everything
docker-compose down

# Stop and remove volumes (clean slate)
docker-compose down -v

# Check Debezium connector
curl http://localhost:8083/connectors/ledger-journal-connector/status

# Access database
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db
```

---

## Next Steps

1. Read [ARCHITECTURE.md](architecture/ARCHITECTURE.md) for deep dive
2. Check [README.md](README.md) for full documentation
3. Run tests: `cd ledger-service && mvn test`
4. Try compensation flow (see SAGA examples)
5. Monitor metrics in Grafana

---

**Happy coding! 🎉**
