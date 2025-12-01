# Payment Platform with Ledger Journal + SAGA + Debezium

> **Staff-level architecture** inspired by Stripe, Revolut, and Adyen payment systems.

A production-ready (educational) implementation of an event-driven payment platform featuring:
- 📒 **Ledger Journal** with double-entry bookkeeping
- 🔄 **SAGA Choreography** for distributed transactions
- 📡 **Debezium CDC** for change data capture
- ⚡ **Kafka** for event streaming
- 🔒 **SERIALIZABLE isolation** for strict consistency
- 🎯 **Idempotency** for exactly-once semantics
- 📊 **Prometheus + Grafana** monitoring

---

## 🏗️ Architecture

```
Client → Payments API → Kafka → Ledger Service → PostgreSQL
                                       ↓ WAL
                                   Debezium CDC
                                       ↓ Kafka
                              Balance Projection → PostgreSQL
```

See [ARCHITECTURE.md](architecture/ARCHITECTURE.md) for detailed diagrams.

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Java 17+
- Maven 3.9+
- PostgreSQL 16 (optional for local dev)

### 1. Start Infrastructure

```bash
# Start all services
docker-compose up -d

# Check services are running
docker-compose ps

# Wait for Kafka to be ready (takes ~30 seconds)
docker-compose logs -f kafka
```

### 2. Initialize Database

The SQL schema is automatically applied via `docker-entrypoint-initdb.d`.

Verify:
```bash
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db -c "\dt"
```

You should see:
- `ledger_journal`
- `idempotency_store`
- `account_balances`
- `saga_state`
- `compensation_log`

### 3. Register Debezium Connector

```bash
# Wait for Debezium Connect to be ready
curl http://localhost:8083/

# Register the connector
./debezium/register-connector.sh

# Or manually:
curl -X POST http://localhost:8083/connectors/ \
  -H "Content-Type: application/json" \
  -d @debezium/register-connector.json

# Check status
curl http://localhost:8083/connectors/ledger-journal-connector/status
```

### 4. Build and Run Services

Option A: Docker Compose (recommended)
```bash
# Already running from step 1
docker-compose logs -f payments-api ledger-service balance-projection
```

Option B: Local Development
```bash
# Terminal 1: Payments API
cd payments-api
mvn spring-boot:run

# Terminal 2: Ledger Service
cd ledger-service
mvn spring-boot:run

# Terminal 3: Balance Projection
cd balance-projection
mvn spring-boot:run
```

---

## 📝 Usage Examples

### Transfer Money

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "txn_001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.50,
    "currency": "USD",
    "description": "Payment for invoice #123"
  }'
```

Response:
```json
{
  "transaction_id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "idempotency_key": "txn_001",
  "status": "ACCEPTED",
  "message": "Transfer command accepted"
}
```

### Test Idempotency

Send the same request again with same `idempotency_key`:
```bash
# Same request - should return cached response
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "txn_001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.50,
    "currency": "USD"
  }'
```

### Check Ledger Journal

```bash
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db
```

```sql
-- View journal entries
SELECT offset, transaction_id, account_id, entry_type, amount, currency
FROM ledger_journal
ORDER BY offset DESC
LIMIT 10;

-- Verify double-entry balance (should be 0)
SELECT transaction_id,
       SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END) as balance
FROM ledger_journal
GROUP BY transaction_id;

-- Check idempotency
SELECT * FROM idempotency_store ORDER BY created_at DESC LIMIT 5;
```

### Check Account Balances

```sql
SELECT account_id, balance, currency, last_offset, version
FROM account_balances;
```

### View CDC Events

```bash
# Open Kafka UI
open http://localhost:8080

# Navigate to: Topics → ledger.public.ledger_journal
```

Or via CLI:
```bash
docker exec -it ledger-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic ledger.public.ledger_journal \
  --from-beginning \
  --max-messages 5
```

---

## 🧪 Testing

### Unit Tests

```bash
# Test Ledger Service
cd ledger-service
mvn test

# Test Balance Projection
cd balance-projection
mvn test
```

### Integration Tests

```bash
# Start infrastructure first
docker-compose up -d postgres kafka

# Run integration tests
mvn verify
```

### Key Test Scenarios

1. ✅ **Single journal entry insertion** (SERIALIZABLE)
2. ✅ **Idempotency** - duplicate commands ignored
3. ✅ **100 parallel inserts** - no duplicates under concurrency
4. ✅ **Gap-free offsets** - sequential sequence
5. ✅ **Balance projection** - CREDIT/DEBIT calculation
6. ✅ **CDC idempotency** - duplicate events ignored

---

## 📊 Monitoring

### Prometheus Metrics

```bash
open http://localhost:9090

# Query examples:
# - ledger_journal_entries_total
# - ledger_idempotency_hits_total
# - ledger_retries_total
# - balance_updates_total
```

### Grafana Dashboards

```bash
open http://localhost:3000
# Login: admin / admin
```

Import dashboard from `monitoring/grafana-dashboard.json` (if provided).

### Health Checks

```bash
# Payments API
curl http://localhost:8081/actuator/health

# Ledger Service
curl http://localhost:8082/actuator/health

# Balance Projection
curl http://localhost:8084/actuator/health
```

### Kafka UI

```bash
open http://localhost:8080

# Monitor:
# - Topics
# - Consumer groups
# - Consumer lag
# - Message throughput
```

---

## 🔧 Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `SPRING_KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | Kafka brokers |
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/ledger_db` | PostgreSQL URL |
| `SPRING_DATASOURCE_USERNAME` | `ledger_user` | DB username |
| `SPRING_DATASOURCE_PASSWORD` | `ledger_pass` | DB password |

### Docker Profiles

```bash
# Use docker profile for services
export SPRING_PROFILES_ACTIVE=docker

# Or in docker-compose.yml
environment:
  SPRING_PROFILES_ACTIVE: docker
```

---

## 🔍 Troubleshooting

### Issue: Debezium connector not starting

```bash
# Check Debezium Connect logs
docker-compose logs debezium

# Verify PostgreSQL replication slot
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db \
  -c "SELECT * FROM pg_replication_slots;"

# Delete and recreate connector
curl -X DELETE http://localhost:8083/connectors/ledger-journal-connector
./debezium/register-connector.sh
```

### Issue: Serialization conflicts

This is expected under high concurrency. The system automatically retries (up to 3 times).

Check metrics:
```bash
curl http://localhost:8082/actuator/metrics/ledger.retries
```

### Issue: Balance projection lag

Check consumer lag in Kafka UI:
```bash
open http://localhost:8080/ui/clusters/local/consumer-groups/balance-projection-group
```

---

## 📚 Learning Resources

### Key Concepts Implemented

1. **Ledger Journal**: Immutable append-only log (like Stripe's Ledger)
2. **Double-Entry Bookkeeping**: Every transaction has DEBIT + CREDIT
3. **SERIALIZABLE Isolation**: Prevents phantom reads, ensures gap-free offsets
4. **Idempotency**: Exactly-once semantics via idempotency keys
5. **SAGA Choreography**: Event-driven distributed transactions
6. **CDC (Change Data Capture)**: Real-time data propagation
7. **Event Sourcing**: Journal as source of truth
8. **CQRS**: Command (write) and Query (read) separation
9. **Eventual Consistency**: Balances updated asynchronously
10. **Compensating Transactions**: Reverse entries for rollback

### References

- [Stripe: Designing robust and predictable APIs](https://stripe.com/blog/idempotency)
- [Martin Fowler: Event Sourcing](https://martinfowler.com/eaaDev/EventSourcing.html)
- [SAGA Pattern](https://microservices.io/patterns/data/saga.html)
- [Debezium Documentation](https://debezium.io/documentation/)

---

## 🤝 Contributing

This is an educational project. Pull requests welcome!

### Development Setup

```bash
# Clone
git clone <repo-url>
cd ledger

# Build
mvn clean install

# Run tests
mvn test

# Format code
mvn spotless:apply
```

---

## 📄 License

MIT License - see LICENSE file for details.

---

## 🙏 Credits

Designed with inspiration from:
- Stripe's Ledger architecture
- Revolut's transaction processing
- Adyen's payment platform
- Martin Kleppmann's "Designing Data-Intensive Applications"

---

## 🎯 Production Considerations

**This is an educational project.** For production use, consider:

1. ✅ **Security**: 
   - TLS for Kafka
   - DB encryption at rest
   - API authentication (OAuth2/JWT)
   - Secrets management (Vault)

2. ✅ **Scalability**:
   - Kafka partitioning strategy
   - Database sharding
   - Connection pooling tuning
   - Horizontal scaling of services

3. ✅ **Reliability**:
   - Dead letter queues
   - Circuit breakers
   - Retry policies with exponential backoff
   - Graceful degradation

4. ✅ **Observability**:
   - Distributed tracing (Jaeger/Zipkin)
   - Structured logging (ELK stack)
   - Alerting (PagerDuty/OpsGenie)
   - SLO/SLI tracking

5. ✅ **Compliance**:
   - Audit logging
   - Data retention policies
   - GDPR compliance
   - PCI DSS (for card payments)

---

## 📞 Support

For questions or issues:
- Open a GitHub issue
- Check [ARCHITECTURE.md](architecture/ARCHITECTURE.md)
- Review logs: `docker-compose logs -f`

---

**Built with ❤️ for learning event-driven architectures**
