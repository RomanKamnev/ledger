#!/bin/bash

echo "Waiting for Debezium Connect to be ready..."
until curl -s http://localhost:8083/ > /dev/null; do
  echo "Debezium Connect is not ready yet. Waiting..."
  sleep 5
done

echo "Debezium Connect is ready. Registering connector..."

curl -i -X POST \
  -H "Accept:application/json" \
  -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ \
  -d @debezium/register-connector.json

echo ""
echo "Connector registered successfully!"
echo "Check status: curl http://localhost:8083/connectors/ledger-journal-connector/status"
