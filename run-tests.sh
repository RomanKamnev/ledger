#!/bin/bash
set -e

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

run_unit_tests() {
    echo "Running unit tests..."
    mvn test -DskipIntegrationTests=true
}

run_integration_tests() {
    echo "Running integration tests..."
    mvn verify -DskipUnitTests=true
}

run_all_tests() {
    echo "Running all tests..."
    mvn verify
}

run_load_tests() {
    echo "Running load tests..."
    cd load-tests
    mvn gatling:test
    cd ..
}

generate_reports() {
    echo "Generating test reports..."
    mvn surefire-report:report
    mvn jacoco:report
}

case "${1:-all}" in
    unit)
        run_unit_tests
        ;;
    integration)
        run_integration_tests
        ;;
    load)
        run_load_tests
        ;;
    all)
        run_all_tests
        ;;
    report)
        generate_reports
        ;;
    *)
        echo "Usage: $0 {unit|integration|load|all|report}"
        exit 1
        ;;
esac

echo "Tests completed successfully!"