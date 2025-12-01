.PHONY: help start stop restart logs clean test build register-connector

help:
	@echo "Available commands:"
	@echo "  make start              - Start all services"
	@echo "  make stop               - Stop all services"
	@echo "  make restart            - Restart all services"
	@echo "  make logs               - Tail logs"
	@echo "  make clean              - Stop and remove volumes"
	@echo "  make test               - Run tests"
	@echo "  make build              - Build all services"
	@echo "  make register-connector - Register Debezium connector"

start:
	docker-compose up -d
	@echo "Waiting for services to start..."
	@sleep 30
	@echo "Services started! Register Debezium connector with: make register-connector"

stop:
	docker-compose down

restart:
	docker-compose restart

logs:
	docker-compose logs -f

clean:
	docker-compose down -v
	mvn clean

test:
	mvn test

build:
	mvn clean install -DskipTests

register-connector:
	@echo "Registering Debezium connector..."
	@sleep 5
	./debezium/register-connector.sh
	@echo "Connector registered!"

quick-test:
	@echo "Sending test transfer..."
	@curl -X POST http://localhost:8081/api/v1/payments/transfer \
	  -H "Content-Type: application/json" \
	  -d '{"idempotency_key":"test_$(shell date +%s)","from_account":"ACC001","to_account":"ACC002","amount":100.00,"currency":"USD"}'
	@echo "\n\nCheck journal:"
	@docker exec ledger-postgres psql -U ledger_user -d ledger_db -c "SELECT * FROM ledger_journal ORDER BY offset DESC LIMIT 4;"
