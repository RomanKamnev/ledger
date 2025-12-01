# Compensation Transaction Example

## Trigger Compensation

```bash
# Publish compensation request to Kafka
docker exec -it ledger-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic ledger.compensation.request
```

Then send JSON:
```json
{
  "saga_id": "saga_123",
  "transaction_id": "<original_tx_id>",
  "idempotency_key": "comp_test_001",
  "from_account": "ACC001",
  "to_account": "ACC002",
  "amount": "500.00",
  "currency": "USD",
  "reason": "Failed compliance check"
}
```

## Verify Results

```sql
SELECT * FROM compensation_log WHERE saga_id = 'saga_123';
SELECT * FROM ledger_journal WHERE idempotency_key LIKE '%comp_test%';
```
