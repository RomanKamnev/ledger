#!/bin/bash
set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

check_docker() {
    if ! command -v docker &> /dev/null; then
        log_error "Docker not installed"
        exit 1
    fi
    log_success "Docker found: $(docker --version)"
}

stop_existing_postgres() {
    log_info "Stopping existing PostgreSQL containers..."
    docker stop ledger-postgres 2>/dev/null || true
    docker rm ledger-postgres 2>/dev/null || true
}

start_postgres() {
    log_info "Starting PostgreSQL container..."

    docker run -d \
        --name ledger-postgres \
        -e POSTGRES_DB=ledger_db \
        -e POSTGRES_USER=ledger_user \
        -e POSTGRES_PASSWORD=ledger_pass \
        -e POSTGRES_INITDB_ARGS="-c wal_level=logical" \
        -p 5432:5432 \
        -v "$(pwd)/sql/init.sql:/docker-entrypoint-initdb.d/init.sql" \
        -v ledger-postgres-data:/var/lib/postgresql/data \
        postgres:16-alpine \
        postgres \
        -c wal_level=logical \
        -c max_wal_senders=10 \
        -c max_replication_slots=10

    log_success "PostgreSQL container started"
}

wait_for_postgres() {
    log_info "Waiting for PostgreSQL to be ready..."

    for i in {1..30}; do
        if docker exec ledger-postgres pg_isready -U ledger_user -d ledger_db &> /dev/null; then
            log_success "PostgreSQL is ready"
            return 0
        fi
        echo -n "."
        sleep 2
    done

    log_error "PostgreSQL failed to start within timeout"
    docker logs ledger-postgres
    exit 1
}

verify_database() {
    log_info "Verifying database setup..."

    TABLES=$(docker exec ledger-postgres psql -U ledger_user -d ledger_db -t -c \
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public';")

    log_info "Found $TABLES tables in database"

    docker exec ledger-postgres psql -U ledger_user -d ledger_db -c "\dt"
}

show_connection_info() {
    echo ""
    echo "========================================================================"
    log_success "PostgreSQL deployed successfully!"
    echo "========================================================================"
    echo ""
    echo "Connection Details:"
    echo "  Host:     localhost"
    echo "  Port:     5432"
    echo "  Database: ledger_db"
    echo "  User:     ledger_user"
    echo "  Password: ledger_pass"
    echo ""
    echo "JDBC URL: jdbc:postgresql://localhost:5432/ledger_db"
    echo ""
    echo "Connect:"
    echo "  docker exec -it ledger-postgres psql -U ledger_user -d ledger_db"
    echo ""
    echo "Stop:"
    echo "  docker stop ledger-postgres"
    echo ""
    echo "Remove:"
    echo "  docker stop ledger-postgres && docker rm ledger-postgres"
    echo ""
    echo "Clean data:"
    echo "  docker volume rm ledger-postgres-data"
    echo ""
    echo "========================================================================"
}

main() {
    log_info "Deploying PostgreSQL for Ledger Platform"

    check_docker
    stop_existing_postgres
    start_postgres
    wait_for_postgres
    verify_database
    show_connection_info
}

main