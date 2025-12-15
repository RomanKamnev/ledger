#!/bin/bash
set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Configuration
MINIKUBE_IP=${MINIKUBE_IP:-$(minikube ip 2>/dev/null || echo "192.168.49.2")}
PROMETHEUS_URL="${PROMETHEUS_URL:-http://${MINIKUBE_IP}:30114}"
OUTPUT_DIR="${OUTPUT_DIR:-./metrics-reports}"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
REPORT_FILE="$OUTPUT_DIR/metrics_${TIMESTAMP}.txt"

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Create output directory
mkdir -p "$OUTPUT_DIR"

# Query Prometheus and format for LLM
query_prometheus() {
    local query="$1"
    local result=$(curl -s "${PROMETHEUS_URL}/api/v1/query?query=${query}" | jq -r '.data.result')
    echo "$result"
}

query_prometheus_range() {
    local query="$1"
    local duration="$2"

    # Convert duration to seconds (simple parser for m/h suffixes)
    local seconds=300  # default 5 minutes
    if [[ "$duration" =~ ^([0-9]+)m$ ]]; then
        seconds=$((${BASH_REMATCH[1]} * 60))
    elif [[ "$duration" =~ ^([0-9]+)h$ ]]; then
        seconds=$((${BASH_REMATCH[1]} * 3600))
    elif [[ "$duration" =~ ^([0-9]+)s$ ]]; then
        seconds=${BASH_REMATCH[1]}
    fi

    local end_time=$(date +%s)
    local start_time=$((end_time - seconds))

    local result=$(curl -s "${PROMETHEUS_URL}/api/v1/query_range?query=${query}&start=${start_time}&end=${end_time}&step=15s" | jq -r '.data.result')
    echo "$result"
}

format_metric() {
    local name="$1"
    local value="$2"
    printf "  %-50s: %s\n" "$name" "$value"
}

extract_value() {
    echo "$1" | jq -r 'if length > 0 and (.[0].value[1] != null) then .[0].value[1] else "N/A" end'
}

extract_numeric() {
    echo "$1" | jq -r 'if length > 0 and (.[0].value[1] != null) then try (.[0].value[1] | tonumber) catch "N/A" else "N/A" end'
}

bytes_to_mb() {
    local value=$(extract_numeric "$1")
    if [[ "$value" == "N/A" ]]; then
        echo "N/A"
    else
        awk -v val="$value" 'BEGIN { printf "%.0f", val / (1024 * 1024) }'
    fi
}

seconds_to_ms() {
    local value=$(extract_numeric "$1")
    if [[ "$value" == "N/A" ]]; then
        echo "N/A"
    else
        awk -v val="$value" 'BEGIN { printf "%.0f", val * 1000 }'
    fi
}

ratio_to_percent() {
    local numerator="$1"
    local denominator="$2"
    if [[ "$numerator" == "N/A" || "$denominator" == "N/A" || "$denominator" == "0" ]]; then
        echo "N/A"
    else
        awk -v num="$numerator" -v den="$denominator" 'BEGIN { printf "%.0f", (num / den) * 100 }'
    fi
}

extract_max() {
    echo "$1" | jq -r 'if length > 0 then [.[] | .value[1] | tonumber? // 0] | max else "N/A" end'
}

extract_avg() {
    echo "$1" | jq -r 'if length > 0 then ([.[] | .value[1] | tonumber? // 0] | add / length) else "N/A" end'
}

extract_p95() {
    echo "$1" | jq -r 'if length > 0 then ([.[] | .value[1] | tonumber? // 0] | sort | .[(.| length * 0.95 | floor)]) else "N/A" end'
}

collect_metrics() {
    local duration="${1:-5m}"

    log_info "Collecting metrics from last $duration..."

    exec > >(tee "$REPORT_FILE")

    echo "=============================================="
    echo "METRICS REPORT FOR LLM ANALYSIS"
    echo "=============================================="
    echo "Timestamp: $(date)"
    echo "Collection Period: $duration"
    echo ""

    echo "=============================================="
    echo "1. JVM MEMORY METRICS"
    echo "=============================================="

    # Heap memory
    heap_used=$(query_prometheus 'jvm_memory_used_bytes{area="heap"}')
    heap_max=$(query_prometheus 'jvm_memory_max_bytes{area="heap"}')
    heap_committed=$(query_prometheus 'jvm_memory_committed_bytes{area="heap"}')

    heap_used_value=$(extract_numeric "$heap_used")
    heap_max_value=$(extract_numeric "$heap_max")

    format_metric "Heap Used (MB)" "$(bytes_to_mb "$heap_used")"
    format_metric "Heap Max (MB)" "$(bytes_to_mb "$heap_max")"
    format_metric "Heap Committed (MB)" "$(bytes_to_mb "$heap_committed")"
    format_metric "Heap Utilization (%)" "$(ratio_to_percent "$heap_used_value" "$heap_max_value")"

    # Non-heap memory
    nonheap_used=$(query_prometheus 'jvm_memory_used_bytes{area="nonheap"}')
    format_metric "Non-Heap Used (MB)" "$(bytes_to_mb "$nonheap_used")"

    echo ""
    echo "=============================================="
    echo "2. GARBAGE COLLECTION METRICS"
    echo "=============================================="

    # GC pause time
    gc_pause_range=$(query_prometheus_range "rate(jvm_gc_pause_seconds_sum[1m])" "$duration")
    gc_pause_max=$(extract_max "$gc_pause_range")
    gc_pause_avg=$(extract_avg "$gc_pause_range")

    format_metric "GC Pause Max (seconds)" "$gc_pause_max"
    format_metric "GC Pause Avg (seconds)" "$gc_pause_avg"

    # GC count
    gc_count=$(query_prometheus 'rate(jvm_gc_pause_seconds_count[5m])')
    format_metric "GC Rate (pauses/sec)" "$(extract_value "$gc_count")"

    # Memory allocation/promotion
    alloc_rate=$(query_prometheus 'rate(jvm_gc_memory_allocated_bytes_total[5m])')
    promo_rate=$(query_prometheus 'rate(jvm_gc_memory_promoted_bytes_total[5m])')

    format_metric "Memory Allocation Rate (MB/s)" "$(bytes_to_mb "$alloc_rate")"
    format_metric "Memory Promotion Rate (MB/s)" "$(bytes_to_mb "$promo_rate")"

    echo ""
    echo "=============================================="
    echo "3. THREAD METRICS"
    echo "=============================================="

    threads_live=$(query_prometheus 'jvm_threads_live_threads')
    threads_daemon=$(query_prometheus 'jvm_threads_daemon_threads')
    threads_peak=$(query_prometheus 'jvm_threads_peak_threads')

    format_metric "Live Threads" "$(extract_value "$threads_live")"
    format_metric "Daemon Threads" "$(extract_value "$threads_daemon")"
    format_metric "Peak Threads" "$(extract_value "$threads_peak")"

    echo ""
    echo "=============================================="
    echo "4. HTTP REQUEST METRICS"
    echo "=============================================="

    # Request rate
    request_rate=$(query_prometheus 'rate(http_server_requests_seconds_count[5m])')
    format_metric "Request Rate (req/sec)" "$(extract_value "$request_rate")"

    # Latency percentiles
    latency_p50=$(query_prometheus 'histogram_quantile(0.50, rate(http_server_requests_seconds_bucket[5m]))')
    latency_p95=$(query_prometheus 'histogram_quantile(0.95, rate(http_server_requests_seconds_bucket[5m]))')
    latency_p99=$(query_prometheus 'histogram_quantile(0.99, rate(http_server_requests_seconds_bucket[5m]))')
    latency_max_range=$(query_prometheus_range 'histogram_quantile(1.0, rate(http_server_requests_seconds_bucket[1m]))' "$duration")

    format_metric "Latency p50 (ms)" "$(seconds_to_ms "$latency_p50")"
    format_metric "Latency p95 (ms)" "$(seconds_to_ms "$latency_p95")"
    format_metric "Latency p99 (ms)" "$(seconds_to_ms "$latency_p99")"
    latency_max_value=$(extract_max "$latency_max_range")
    if [[ "$latency_max_value" == "N/A" ]]; then
        format_metric "Latency Max (ms)" "N/A"
    else
        format_metric "Latency Max (ms)" "$(awk -v val="$latency_max_value" 'BEGIN { printf "%.0f", val * 1000 }')"
    fi

    # Error rate
    error_rate=$(query_prometheus 'rate(http_server_requests_seconds_count{status=~"5.."}[5m])')
    total_rate=$(query_prometheus 'rate(http_server_requests_seconds_count[5m])')

    error_rate_value=$(extract_numeric "$error_rate")
    total_rate_value=$(extract_numeric "$total_rate")
    format_metric "Error Rate (errors/sec)" "$error_rate_value"
    format_metric "Error Percentage (%)" "$(ratio_to_percent "$error_rate_value" "$total_rate_value")"

    echo ""
    echo "=============================================="
    echo "5. DATABASE CONNECTION POOL METRICS"
    echo "=============================================="

    # HikariCP metrics
    pool_active=$(query_prometheus 'hikaricp_connections_active')
    pool_idle=$(query_prometheus 'hikaricp_connections_idle')
    pool_pending=$(query_prometheus 'hikaricp_connections_pending')
    pool_total=$(query_prometheus 'hikaricp_connections')
    pool_max=$(query_prometheus 'hikaricp_connections_max')
    pool_min=$(query_prometheus 'hikaricp_connections_min')

    # Connection wait time
    pool_wait_range=$(query_prometheus_range 'hikaricp_connections_acquire_seconds' "$duration")
    pool_wait_max=$(extract_max "$pool_wait_range")
    pool_wait_avg=$(extract_avg "$pool_wait_range")

    # Connection timeout count
    pool_timeout=$(query_prometheus 'hikaricp_connections_timeout_total')

    format_metric "Active Connections" "$(extract_value "$pool_active")"
    format_metric "Idle Connections" "$(extract_value "$pool_idle")"
    format_metric "Pending Connections" "$(extract_value "$pool_pending")"
    format_metric "Total Connections" "$(extract_value "$pool_total")"
    format_metric "Max Pool Size" "$(extract_value "$pool_max")"
    format_metric "Min Pool Size" "$(extract_value "$pool_min")"
    pool_active_value=$(extract_numeric "$pool_active")
    pool_max_value=$(extract_numeric "$pool_max")
    format_metric "Pool Utilization (%)" "$(ratio_to_percent "$pool_active_value" "$pool_max_value")"
    if [[ "$pool_wait_max" == "N/A" ]]; then
        format_metric "Connection Wait Max (ms)" "N/A"
    else
        format_metric "Connection Wait Max (ms)" "$(awk -v val="$pool_wait_max" 'BEGIN { printf "%.0f", val * 1000 }')"
    fi

    if [[ "$pool_wait_avg" == "N/A" ]]; then
        format_metric "Connection Wait Avg (ms)" "N/A"
    else
        format_metric "Connection Wait Avg (ms)" "$(awk -v val="$pool_wait_avg" 'BEGIN { printf "%.0f", val * 1000 }')"
    fi
    format_metric "Connection Timeouts" "$(extract_value "$pool_timeout")"

    echo ""
    echo "=============================================="
    echo "6. CPU METRICS"
    echo "=============================================="

    system_cpu=$(query_prometheus 'system_cpu_usage')
    process_cpu=$(query_prometheus 'process_cpu_usage')

    system_cpu_value=$(extract_numeric "$system_cpu")
    process_cpu_value=$(extract_numeric "$process_cpu")
    format_metric "System CPU Usage (%)" "$(ratio_to_percent "$system_cpu_value" 1)"
    format_metric "Process CPU Usage (%)" "$(ratio_to_percent "$process_cpu_value" 1)"

    echo ""
    echo "=============================================="
    echo "7. KAFKA CONSUMER METRICS"
    echo "=============================================="

    kafka_lag=$(query_prometheus 'kafka_consumer_fetch_manager_records_lag')
    kafka_lag_max=$(query_prometheus 'kafka_consumer_fetch_manager_records_lag_max')

    format_metric "Consumer Lag (records)" "$(extract_value "$kafka_lag")"
    format_metric "Consumer Lag Max (records)" "$(extract_value "$kafka_lag_max")"

    echo ""
    echo "=============================================="
    echo "8. RESILIENCE4J METRICS (if available)"
    echo "=============================================="

    # Circuit breaker
    cb_calls=$(query_prometheus 'resilience4j_circuitbreaker_calls_seconds_count')
    cb_state=$(query_prometheus 'resilience4j_circuitbreaker_state')
    cb_failure_rate=$(query_prometheus 'resilience4j_circuitbreaker_failure_rate')

    if [ "$(echo "$cb_calls" | jq -r 'length')" != "0" ]; then
        format_metric "Circuit Breaker Calls" "$(extract_value "$cb_calls")"
        format_metric "Circuit Breaker State" "$(extract_value "$cb_state")"
        cb_failure_value=$(extract_numeric "$cb_failure_rate")
        format_metric "Circuit Breaker Failure Rate (%)" "$(ratio_to_percent "$cb_failure_value" 1)"
    else
        format_metric "Circuit Breaker" "Not configured"
    fi

    # Bulkhead
    bulkhead_available=$(query_prometheus 'resilience4j_bulkhead_available_concurrent_calls')
    bulkhead_max=$(query_prometheus 'resilience4j_bulkhead_max_allowed_concurrent_calls')

    if [ "$(echo "$bulkhead_available" | jq -r 'length')" != "0" ]; then
        format_metric "Bulkhead Available Permits" "$(extract_value "$bulkhead_available")"
        format_metric "Bulkhead Max Permits" "$(extract_value "$bulkhead_max")"
        bulkhead_available_value=$(extract_numeric "$bulkhead_available")
        bulkhead_max_value=$(extract_numeric "$bulkhead_max")
        if [[ "$bulkhead_available_value" == "N/A" || "$bulkhead_max_value" == "N/A" || "$bulkhead_max_value" == "0" ]]; then
            format_metric "Bulkhead Utilization (%)" "N/A"
        else
            bulkhead_utilization=$(awk -v avail="$bulkhead_available_value" -v max="$bulkhead_max_value" 'BEGIN { printf "%.0f", (1 - (avail / max)) * 100 }')
            format_metric "Bulkhead Utilization (%)" "$bulkhead_utilization"
        fi
    else
        format_metric "Bulkhead" "Not configured"
    fi

    # Rate limiter
    rate_limiter_available=$(query_prometheus 'resilience4j_ratelimiter_available_permissions')

    if [ "$(echo "$rate_limiter_available" | jq -r 'length')" != "0" ]; then
        format_metric "Rate Limiter Available Permits" "$(extract_value "$rate_limiter_available")"
    else
        format_metric "Rate Limiter" "Not configured"
    fi

    # Retry
    retry_calls=$(query_prometheus 'resilience4j_retry_calls_seconds_count')

    if [ "$(echo "$retry_calls" | jq -r 'length')" != "0" ]; then
        format_metric "Retry Calls" "$(extract_value "$retry_calls")"
    else
        format_metric "Retry" "Not configured"
    fi

    echo ""
    echo "=============================================="
    echo "9. SYSTEM RESOURCES"
    echo "=============================================="

    uptime=$(query_prometheus 'process_uptime_seconds')

    uptime_value=$(extract_numeric "$uptime")
    if [[ "$uptime_value" == "N/A" ]]; then
        format_metric "Application Uptime (hours)" "N/A"
    else
        format_metric "Application Uptime (hours)" "$(awk -v val="$uptime_value" 'BEGIN { printf "%.0f", val / 3600 }')"
    fi

    echo ""
    echo "=============================================="
    echo "10. OPTIMIZATION RECOMMENDATIONS CONTEXT"
    echo "=============================================="
    echo ""
    echo "Current JVM Configuration:"
    echo "  - Heap: -Xms512m -Xmx1024m"
    echo "  - GC: G1GC"
    echo "  - JFR: Enabled (profile settings)"
    echo ""
    echo "Current HikariCP Configuration (default):"
    echo "  - maximumPoolSize: 10"
    echo "  - minimumIdle: 10"
    echo "  - connectionTimeout: 30000ms"
    echo "  - idleTimeout: 600000ms"
    echo "  - maxLifetime: 1800000ms"
    echo ""
    echo "Questions for LLM Optimization:"
    echo "  1. Based on heap utilization and GC metrics, should we adjust -Xmx/-Xms?"
    echo "  2. Are GC pause times acceptable? Should we tune G1GC parameters?"
    echo "  3. Is the connection pool sized correctly? Check utilization vs wait times"
    echo "  4. Should we enable Resilience4j bulkhead/circuit breaker?"
    echo "  5. Are there timeout issues? Check p95/p99 latencies vs timeouts"
    echo "  6. Is memory promotion rate high? (indicates premature tenuring)"
    echo "  7. Should we adjust thread pool sizes based on live thread count?"
    echo "  8. Are we experiencing connection pool exhaustion? (pending > 0)"
    echo ""
    echo "=============================================="
    echo "END OF REPORT"
    echo "=============================================="

    log_success "Report saved to: $REPORT_FILE"
}

show_usage() {
    echo "Usage: $0 [duration]"
    echo ""
    echo "Collect Prometheus metrics for LLM-based optimization analysis"
    echo ""
    echo "Arguments:"
    echo "  duration    - Time window to collect metrics (default: 5m)"
    echo "                Examples: 1m, 5m, 15m, 1h"
    echo ""
    echo "Environment Variables:"
    echo "  PROMETHEUS_URL  - Prometheus server URL (default: http://\$(minikube ip):30114)"
    echo "  OUTPUT_DIR      - Output directory (default: ./metrics-reports)"
    echo ""
    echo "Examples:"
    echo "  $0            # Collect last 5 minutes"
    echo "  $0 15m        # Collect last 15 minutes"
    echo "  $0 1h         # Collect last hour"
    echo ""
    echo "Typical workflow:"
    echo "  1. Run load test: ./run-load-tests.sh spike"
    echo "  2. Collect metrics: $0 5m"
    echo "  3. Send report to LLM for optimization recommendations"
}

main() {
    if [ "$1" = "-h" ] || [ "$1" = "--help" ]; then
        show_usage
        exit 0
    fi

    local duration="${1:-5m}"

    # Check if Prometheus is accessible
    if ! curl -s "${PROMETHEUS_URL}/api/v1/query?query=up" > /dev/null; then
        log_error "Cannot connect to Prometheus at $PROMETHEUS_URL"
        log_info "Make sure Prometheus is running and accessible"
        exit 1
    fi

    # Check if jq is installed
    if ! command -v jq &> /dev/null; then
        log_error "jq is required but not installed"
        log_info "Install with: sudo apt-get install jq"
        exit 1
    fi

    collect_metrics "$duration"

    echo ""
    log_info "To send this report to an LLM for optimization:"
    log_info "  cat $REPORT_FILE | pbcopy   # macOS"
    log_info "  cat $REPORT_FILE | xclip    # Linux"
    echo ""
}

main "$@"
