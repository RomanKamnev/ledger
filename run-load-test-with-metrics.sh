#!/bin/bash
set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
NC='\033[0m'

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
METRICS_DIR="$PROJECT_DIR/metrics-reports"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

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

log_section() {
    echo ""
    echo -e "${CYAN}=============================================="
    echo -e "$1"
    echo -e "==============================================${NC}"
    echo ""
}

check_prerequisites() {
    log_info "Checking prerequisites..."

    # Check if services are running
    if ! curl -s http://localhost:8081/actuator/health > /dev/null 2>&1; then
        log_error "Payments API is not running on port 8081"
        log_info "Start services with: docker-compose up -d"
        exit 1
    fi

    # Check if Prometheus is accessible
    PROMETHEUS_URL="http://$(minikube ip):30114"
    if ! curl -s "${PROMETHEUS_URL}/api/v1/query?query=up" > /dev/null 2>&1; then
        log_error "Prometheus is not accessible at $PROMETHEUS_URL"
        log_info "Check if Prometheus is deployed: kubectl get pods -n ledger-platform"
        exit 1
    fi

    # Check if jq is installed
    if ! command -v jq &> /dev/null; then
        log_error "jq is required but not installed"
        log_info "Install with: sudo apt-get install jq"
        exit 1
    fi

    log_success "All prerequisites met"
}

collect_baseline_metrics() {
    log_info "Collecting baseline metrics (before load test)..."

    OUTPUT_DIR="$METRICS_DIR" "$PROJECT_DIR/collect-metrics-for-llm.sh" 1m > /dev/null

    BASELINE_FILE=$(find "$METRICS_DIR" -name "metrics_*.txt" -type f -printf '%T@ %p\n' | sort -n | tail -1 | cut -f2- -d" ")
    mv "$BASELINE_FILE" "$METRICS_DIR/baseline_${TIMESTAMP}.txt"

    log_success "Baseline metrics saved to: $METRICS_DIR/baseline_${TIMESTAMP}.txt"
}

run_load_test() {
    local test_type="$1"

    log_section "RUNNING $test_type LOAD TEST"

    cd "$PROJECT_DIR"
    ./run-load-tests.sh "$test_type"

    log_success "$test_type test completed"
}

collect_post_test_metrics() {
    local test_type="$1"

    log_info "Collecting metrics after $test_type test..."

    # Wait a bit for metrics to stabilize
    sleep 10

    OUTPUT_DIR="$METRICS_DIR" "$PROJECT_DIR/collect-metrics-for-llm.sh" 5m > /dev/null

    METRICS_FILE=$(find "$METRICS_DIR" -name "metrics_*.txt" -type f -printf '%T@ %p\n' | sort -n | tail -1 | cut -f2- -d" ")
    mv "$METRICS_FILE" "$METRICS_DIR/${test_type}_${TIMESTAMP}.txt"

    log_success "Post-test metrics saved to: $METRICS_DIR/${test_type}_${TIMESTAMP}.txt"
}

generate_combined_report() {
    log_section "GENERATING COMBINED REPORT FOR LLM ANALYSIS"

    COMBINED_REPORT="$METRICS_DIR/llm_analysis_${TIMESTAMP}.txt"

    cat > "$COMBINED_REPORT" << 'EOF'
##############################################
# PERFORMANCE ANALYSIS REPORT FOR LLM
##############################################

This report contains metrics collected during load testing of a ledger payment platform.
The system uses:
- Spring Boot microservices
- PostgreSQL with CockroachDB for reads
- Kafka for event streaming
- HikariCP for connection pooling
- G1GC garbage collector

OBJECTIVE: Analyze these metrics and recommend optimizations for:
1. JVM heap size and GC tuning
2. HikariCP connection pool configuration
3. HTTP timeout values
4. Resilience4j bulkhead/circuit breaker settings
5. Thread pool sizing

##############################################
# LOAD TEST SCENARIOS EXECUTED
##############################################

EOF

    if [ -f "$METRICS_DIR/spike_${TIMESTAMP}.txt" ]; then
        echo "✓ Spike Test: Sudden traffic bursts (500 concurrent users)" >> "$COMBINED_REPORT"
    fi

    if [ -f "$METRICS_DIR/stress_${TIMESTAMP}.txt" ]; then
        echo "✓ Stress Test: Gradual ramp-up to 400 req/sec" >> "$COMBINED_REPORT"
    fi

    if [ -f "$METRICS_DIR/load_${TIMESTAMP}.txt" ]; then
        echo "✓ Load Test: Sustained load with 100-200 concurrent users" >> "$COMBINED_REPORT"
    fi

    if [ -f "$METRICS_DIR/idempotency_${TIMESTAMP}.txt" ]; then
        echo "✓ Idempotency Test: Concurrent duplicate requests (lock contention)" >> "$COMBINED_REPORT"
    fi

    echo "" >> "$COMBINED_REPORT"

    # Add baseline
    if [ -f "$METRICS_DIR/baseline_${TIMESTAMP}.txt" ]; then
        cat >> "$COMBINED_REPORT" << 'EOF'
##############################################
# BASELINE METRICS (BEFORE LOAD TEST)
##############################################

EOF
        cat "$METRICS_DIR/baseline_${TIMESTAMP}.txt" >> "$COMBINED_REPORT"
        echo "" >> "$COMBINED_REPORT"
    fi

    # Add each test's metrics
    for test in spike stress load idempotency; do
        if [ -f "$METRICS_DIR/${test}_${TIMESTAMP}.txt" ]; then
            cat >> "$COMBINED_REPORT" << EOF

##############################################
# ${test^^} TEST METRICS
##############################################

EOF
            cat "$METRICS_DIR/${test}_${TIMESTAMP}.txt" >> "$COMBINED_REPORT"
            echo "" >> "$COMBINED_REPORT"
        fi
    done

    # Add analysis prompt
    cat >> "$COMBINED_REPORT" << 'EOF'

##############################################
# SPECIFIC QUESTIONS FOR LLM
##############################################

Based on the metrics above, please provide specific recommendations:

1. JVM TUNING:
   - Is current heap size (-Xms512m -Xmx1024m) appropriate?
   - Should we adjust -XX:MaxGCPauseMillis for G1GC?
   - Is -XX:G1HeapRegionSize properly configured?
   - Are GC pause times impacting latency?

2. CONNECTION POOL TUNING:
   - What should maximumPoolSize be? (current: 10)
   - What should minimumIdle be? (current: 10)
   - Is connectionTimeout appropriate? (current: 30000ms)
   - Are we experiencing pool exhaustion? (check pending connections)

3. TIMEOUT CONFIGURATION:
   - What should HTTP client timeouts be based on p95/p99 latencies?
   - Should we implement connection timeouts?
   - What should read/write timeouts be?

4. RESILIENCE4J PATTERNS:
   - Should we enable circuit breaker? If yes, what thresholds?
   - Should we enable bulkhead? If yes, how many concurrent calls?
   - Should we enable rate limiting? If yes, what rate?
   - Should we enable retry? If yes, how many attempts?

5. THREAD POOL SIZING:
   - Are current thread counts appropriate?
   - Should we use virtual threads (Java 21+)?
   - Is thread contention occurring?

6. MEMORY OPTIMIZATION:
   - Is memory promotion rate too high?
   - Should we adjust -XX:MaxTenuringThreshold?
   - Are we allocating too much in the request path?

7. PERFORMANCE ISSUES:
   - What's the main bottleneck? (CPU, Memory, I/O, Locks)
   - Are errors occurring due to timeouts or resource exhaustion?
   - What's the maximum sustainable throughput?

Please provide SPECIFIC VALUES for each configuration parameter, not just general guidance.
Format recommendations as ready-to-use configuration snippets.

##############################################
# END OF REPORT
##############################################
EOF

    log_success "Combined report generated: $COMBINED_REPORT"
    echo ""
    log_info "Report size: $(wc -l < "$COMBINED_REPORT") lines"
    echo ""
}

show_summary() {
    log_section "TEST SUMMARY"

    echo "Reports generated:"
    echo ""
    ls -lh "$METRICS_DIR"/*_${TIMESTAMP}.txt 2>/dev/null | awk '{printf "  %s  %s\n", $5, $9}' || true
    echo ""

    COMBINED_REPORT="$METRICS_DIR/llm_analysis_${TIMESTAMP}.txt"

    log_success "Ready for LLM analysis!"
    echo ""
    echo "Next steps:"
    echo "  1. Copy report to clipboard:"
    echo "     cat $COMBINED_REPORT | xclip -selection clipboard"
    echo ""
    echo "  2. Send to Claude/GPT with this prompt:"
    echo "     'Analyze these performance metrics and provide specific"
    echo "      optimization recommendations for JVM, connection pools,"
    echo "      timeouts, and resilience patterns.'"
    echo ""
    echo "  3. Apply recommended changes to:"
    echo "     - Dockerfile (JVM args)"
    echo "     - application.yml (HikariCP, timeouts)"
    echo "     - Resilience4j config"
    echo ""
}

show_usage() {
    echo "Usage: $0 {spike|stress|load|idempotency|all|quick}"
    echo ""
    echo "Run load tests and collect metrics for LLM-based optimization analysis"
    echo ""
    echo "Test Types:"
    echo "  spike        - Sudden traffic bursts (tests circuit breaker, pool exhaustion)"
    echo "  stress       - Gradual load increase (finds breaking points)"
    echo "  load         - Standard sustained load test"
    echo "  idempotency  - Concurrent duplicate requests (tests lock contention)"
    echo "  all          - Run all tests sequentially"
    echo "  quick        - Run spike + stress only (recommended for first analysis)"
    echo ""
    echo "Examples:"
    echo "  $0 quick     # Quick analysis (spike + stress)"
    echo "  $0 spike     # Just spike test"
    echo "  $0 all       # Full test suite"
    echo ""
}

main() {
    if [ $# -eq 0 ]; then
        show_usage
        exit 1
    fi

    local test_type="$1"

    mkdir -p "$METRICS_DIR"

    check_prerequisites

    # Collect baseline
    collect_baseline_metrics

    case "$test_type" in
        spike|stress|load|idempotency)
            run_load_test "$test_type"
            collect_post_test_metrics "$test_type"
            ;;
        quick)
            run_load_test "spike"
            collect_post_test_metrics "spike"
            sleep 30  # Cool down
            run_load_test "stress"
            collect_post_test_metrics "stress"
            ;;
        all)
            for test in load spike stress idempotency; do
                run_load_test "$test"
                collect_post_test_metrics "$test"
                if [ "$test" != "idempotency" ]; then
                    log_info "Cooling down for 30 seconds..."
                    sleep 30
                fi
            done
            ;;
        *)
            log_error "Unknown test type: $test_type"
            show_usage
            exit 1
            ;;
    esac

    generate_combined_report
    show_summary
}

main "$@"