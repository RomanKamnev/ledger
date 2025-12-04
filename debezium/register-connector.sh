#!/bin/bash

# Debezium Connector Registration Script
# Registers the outbox event router connector with Debezium

set -e

DEBEZIUM_HOST=${DEBEZIUM_HOST:-localhost}
DEBEZIUM_PORT=${DEBEZIUM_PORT:-8083}
CONNECTOR_NAME="ledger-outbox-connector"

echo "========================================="
echo "Debezium Connector Registration"
echo "========================================="

# Wait for Debezium Connect to be ready
echo "Waiting for Debezium Connect to be ready..."
MAX_RETRIES=30
RETRY_COUNT=0

while [ $RETRY_COUNT -lt $MAX_RETRIES ]; do
    if curl -s -f http://$DEBEZIUM_HOST:$DEBEZIUM_PORT/ > /dev/null 2>&1; then
        echo "✓ Debezium Connect is ready"
        break
    fi
    RETRY_COUNT=$((RETRY_COUNT + 1))
    echo "  Attempt $RETRY_COUNT/$MAX_RETRIES - waiting..."
    sleep 2
done

if [ $RETRY_COUNT -eq $MAX_RETRIES ]; then
    echo "✗ Failed to connect to Debezium after $MAX_RETRIES attempts"
    exit 1
fi

# Check if connector already exists
echo ""
echo "Checking if connector '$CONNECTOR_NAME' already exists..."
if curl -s -f http://$DEBEZIUM_HOST:$DEBEZIUM_PORT/connectors/$CONNECTOR_NAME > /dev/null 2>&1; then
    echo "⚠ Connector '$CONNECTOR_NAME' already exists"
    echo "Deleting existing connector..."
    curl -X DELETE http://$DEBEZIUM_HOST:$DEBEZIUM_PORT/connectors/$CONNECTOR_NAME
    echo "✓ Deleted existing connector"
    sleep 2
fi

# Register new connector
echo ""
echo "Registering connector '$CONNECTOR_NAME'..."
RESPONSE=$(curl -s -X POST \
    -H "Content-Type: application/json" \
    -d @$(dirname "$0")/register-outbox-connector.json \
    http://$DEBEZIUM_HOST:$DEBEZIUM_PORT/connectors)

if echo "$RESPONSE" | grep -q "error"; then
    echo "✗ Failed to register connector:"
    echo "$RESPONSE"
    exit 1
fi

echo "✓ Connector registered successfully"

# Wait for connector to start
echo ""
echo "Waiting for connector to start..."
sleep 3

# Check connector status
echo ""
echo "Checking connector status..."
curl -s http://$DEBEZIUM_HOST:$DEBEZIUM_PORT/connectors/$CONNECTOR_NAME/status

echo ""
echo "========================================="
echo "Registration complete!"
echo "========================================="
