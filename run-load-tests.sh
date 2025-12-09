#!/bin/bash
set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOAD_TESTS_DIR="$PROJECT_DIR/load-tests"

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

check_services() {
    log_info "Checking if services are running..."

    if ! curl -s http://localhost:8081/actuator/health > /dev/null; then
        log_error "Payments API is not running on port 8081"
        log_info "Start services with: docker-compose up -d"
        exit 1
    fi

    log_success "Services are running"
}

run_spike_test() {
    log_info "Running Spike Test..."
    echo ""

    cd "$LOAD_TESTS_DIR"
    mvn gatling:test -Dgatling.simulationClass=simulations.SpikeTest

    log_success "Spike Test completed"
    show_report
}

run_stress_test() {
    log_info "Running Stress Test..."
    echo ""

    cd "$LOAD_TESTS_DIR"
    mvn gatling:test -Dgatling.simulationClass=simulations.StressTest

    log_success "Stress Test completed"
    show_report
}

run_load_test() {
    log_info "Running Load Test..."
    echo ""

    cd "$LOAD_TESTS_DIR"
    mvn gatling:test -Dgatling.simulationClass=simulations.PaymentLoadTest

    log_success "Load Test completed"
    show_report
}

run_idempotency_test() {
    log_info "Running Idempotency Test..."
    echo ""

    cd "$LOAD_TESTS_DIR"
    mvn gatling:test -Dgatling.simulationClass=simulations.IdempotencyTest

    log_success "Idempotency Test completed"
    show_report
}

run_all_tests() {
    log_info "Running all load tests..."
    echo ""

    run_load_test
    echo ""
    run_spike_test
    echo ""
    run_stress_test
    echo ""
    run_idempotency_test
}

run_spike_and_stress() {
    log_info "Running Spike and Stress tests..."
    echo ""

    run_spike_test
    echo ""
    log_info "Waiting 30 seconds before Stress test..."
    sleep 30
    run_stress_test
}

show_report() {
    LATEST_REPORT=$(find "$LOAD_TESTS_DIR/target/gatling" -name "index.html" -type f -printf '%T@ %p\n' | sort -n | tail -1 | cut -f2- -d" ")

    if [ -n "$LATEST_REPORT" ]; then
        echo ""
        log_success "Report available at: file://$LATEST_REPORT"

        if command -v xdg-open &> /dev/null; then
            log_info "Opening report in browser..."
            xdg-open "$LATEST_REPORT" 2>/dev/null &
        elif command -v open &> /dev/null; then
            log_info "Opening report in browser..."
            open "$LATEST_REPORT" 2>/dev/null &
        fi
    fi
}

show_usage() {
    echo "Usage: $0 {spike|stress|spike-stress|load|idempotency|all}"
    echo ""
    echo "Tests:"
    echo "  spike          - Run spike test (sudden traffic bursts)"
    echo "  stress         - Run stress test (gradual load increase)"
    echo "  spike-stress   - Run spike and stress tests sequentially"
    echo "  load           - Run standard load test"
    echo "  idempotency    - Run idempotency test"
    echo "  all            - Run all tests"
    echo ""
    echo "Examples:"
    echo "  $0 spike"
    echo "  $0 spike-stress"
    echo "  $0 all"
}

main() {
    if [ $# -eq 0 ]; then
        show_usage
        exit 1
    fi

    check_services

    case "${1}" in
        spike)
            run_spike_test
            ;;
        stress)
            run_stress_test
            ;;
        spike-stress)
            run_spike_and_stress
            ;;
        load)
            run_load_test
            ;;
        idempotency)
            run_idempotency_test
            ;;
        all)
            run_all_tests
            ;;
        *)
            log_error "Unknown test: $1"
            echo ""
            show_usage
            exit 1
            ;;
    esac

    echo ""
    log_success "All tests completed successfully!"
}

main "$@"