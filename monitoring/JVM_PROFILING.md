# JVM Profiling Guide

Comprehensive guide for profiling and debugging JVM performance issues in Ledger Service.

---

## 1. JVM Arguments for Production Monitoring

Add these JVM arguments to ledger-service for enhanced profiling:

```bash
# GC Logging (G1GC recommended for low-latency applications)
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200
-XX:+PrintGCDetails
-XX:+PrintGCDateStamps
-XX:+PrintGCTimeStamps
-XX:+PrintHeapAtGC
-Xloggc:/var/log/ledger-service/gc.log
-XX:+UseGCLogFileRotation
-XX:NumberOfGCLogFiles=10
-XX:GCLogFileSize=100M

# Heap Dump on OutOfMemoryError
-XX:+HeapDumpOnOutOfMemoryError
-XX:HeapDumpPath=/var/log/ledger-service/heap-dumps/

# JMX Monitoring (for VisualVM, JConsole)
-Dcom.sun.management.jmxremote
-Dcom.sun.management.jmxremote.port=9010
-Dcom.sun.management.jmxremote.authenticate=false
-Dcom.sun.management.jmxremote.ssl=false
-Djava.rmi.server.hostname=localhost

# Performance Optimization
-XX:+UseStringDeduplication      # Reduce String memory usage
-XX:+AlwaysPreTouch              # Touch all heap memory at startup
-XX:+DisableExplicitGC           # Prevent System.gc() calls
```

### Docker Compose Integration

Update `docker-compose.yml` for ledger-service:

```yaml
ledger-service:
  environment:
    JAVA_OPTS: >-
      -XX:+UseG1GC
      -XX:MaxGCPauseMillis=200
      -XX:+HeapDumpOnOutOfMemoryError
      -XX:HeapDumpPath=/heap-dumps/
      -Xloggc:/gc-logs/gc.log
      -XX:+PrintGCDetails
      -Dcom.sun.management.jmxremote
      -Dcom.sun.management.jmxremote.port=9010
      -Dcom.sun.management.jmxremote.authenticate=false
      -Dcom.sun.management.jmxremote.ssl=false
  volumes:
    - ./logs/ledger-service/gc-logs:/gc-logs
    - ./logs/ledger-service/heap-dumps:/heap-dumps
  ports:
    - "8082:8082"
    - "9010:9010"  # JMX port for profiling
```

---

## 2. Async Profiler (Production-Safe CPU/Memory Profiling)

### Installation

```bash
# Download async-profiler
wget https://github.com/jvm-profiling-tools/async-profiler/releases/download/v2.9/async-profiler-2.9-linux-x64.tar.gz
tar -xzf async-profiler-2.9-linux-x64.tar.gz
cd async-profiler-2.9-linux-x64
```

### CPU Profiling

```bash
# Start CPU profiling (60 seconds)
./profiler.sh -d 60 -f /tmp/cpu-profile.html <PID>

# Profile specific threads (e.g., kafka-consumer threads)
./profiler.sh -d 60 -f /tmp/kafka-consumer-cpu.html -t <PID>

# Flame graph output
./profiler.sh -d 60 -f /tmp/flamegraph.svg <PID>
```

### Memory Allocation Profiling

```bash
# Profile heap allocations
./profiler.sh -d 60 -e alloc -f /tmp/alloc-profile.html <PID>

# Profile specific allocation size (e.g., > 1KB)
./profiler.sh -d 60 -e alloc --alloc 1k -f /tmp/large-alloc.html <PID>
```

### Lock Contention Profiling

```bash
# Profile lock contention (useful for SERIALIZABLE isolation analysis)
./profiler.sh -d 60 -e lock -f /tmp/lock-contention.html <PID>
```

---

## 3. Heap Dump Analysis

### Manual Heap Dump

```bash
# Create heap dump manually
jmap -dump:live,format=b,file=/tmp/heap-dump.hprof <PID>

# Or via actuator endpoint
curl -X POST http://localhost:8082/actuator/heapdump --output heap-dump.hprof
```

### Analyze with Eclipse MAT

```bash
# Download Eclipse Memory Analyzer
wget https://www.eclipse.org/downloads/download.php?file=/mat/1.14.0/rcp/MemoryAnalyzer-1.14.0.20230315-linux.gtk.x86_64.zip

# Analyze heap dump
./MemoryAnalyzer heap-dump.hprof
```

**Key Analysis Points:**
- **Leak Suspects**: Automatic leak detection
- **Dominator Tree**: Which objects retain most memory
- **Histogram**: Object count by class
- **Thread Overview**: Thread-local allocations

---

## 4. Thread Dump Analysis

### Capture Thread Dump

```bash
# Via jstack
jstack <PID> > thread-dump.txt

# Via actuator
curl http://localhost:8082/actuator/threaddump > thread-dump.json

# Multiple thread dumps (for deadlock detection)
for i in {1..5}; do
  jstack <PID> > thread-dump-$i.txt
  sleep 5
done
```

### Analyze Thread Dumps

**Look for:**
1. **BLOCKED threads** - contention on locks
2. **WAITING threads** - excessive waiting (backpressure indicator)
3. **RUNNABLE threads** - CPU-intensive operations
4. **kafka-consumer-*** threads - should be processing, not waiting

**Tools:**
- [FastThread](https://fastthread.io/) - Online thread dump analyzer
- [TDA](https://github.com/irockel/tda) - Thread Dump Analyzer GUI

---

## 5. GC Log Analysis

### Analyze GC Logs

**Tools:**
- [GCEasy](https://gceasy.io/) - Upload gc.log for analysis
- [GCViewer](https://github.com/chewiebug/GCViewer) - GUI tool

**Key Metrics:**
- **GC Pause Time**: Should be < 200ms
- **GC Frequency**: Too frequent = memory pressure
- **Heap Usage After GC**: Should stabilize, not continuously grow (memory leak)
- **Promotion Rate**: High = short-lived objects surviving to old gen

---

## 6. Continuous Profiling with Pyroscope

### Setup Pyroscope Server

```yaml
# docker-compose.yml
pyroscope:
  image: pyroscope/pyroscope:latest
  container_name: ledger-pyroscope
  ports:
    - "4040:4040"
  command:
    - "server"
```

### Integrate Pyroscope in Ledger Service

Add dependency to `pom.xml`:

```xml
<dependency>
    <groupId>io.pyroscope</groupId>
    <artifactId>agent</artifactId>
    <version>0.12.0</version>
</dependency>
```

Add Java agent:

```bash
JAVA_OPTS="$JAVA_OPTS -javaagent:/path/to/pyroscope.jar=serverAddress=http://pyroscope:4040,applicationName=ledger-service"
```

Access dashboard: `http://localhost:4040`

---

## 7. Profiling Checklist for Performance Issues

### Issue: High Kafka Consumer Lag

1. **Check thread pool metrics**: `executor_queued_tasks`, `executor_active_threads`
2. **Profile CPU**: Are threads CPU-bound or I/O-bound?
3. **Check GC**: Is GC causing pauses?
4. **Analyze thread dumps**: Are threads blocked on DB connections?

### Issue: High Serialization Conflict Rate

1. **Profile lock contention**: `async-profiler -e lock`
2. **Check transaction duration**: Prometheus metric `ledger_journal_write_time`
3. **Analyze SQL queries**: Enable JDBC logging
4. **Reduce concurrency**: Lower thread pool size

### Issue: Memory Leak

1. **Compare multiple heap dumps**: Diff before/after load test
2. **Check Dominator Tree**: Which objects growing?
3. **Analyze finalizer queue**: Objects waiting for GC
4. **Check ThreadLocal usage**: Common leak source

### Issue: CPU Spikes

1. **CPU profiling**: `async-profiler -d 60`
2. **Check flame graph**: Which methods consuming CPU?
3. **Thread dumps**: Are all threads RUNNABLE?
4. **GC analysis**: Is GC thrashing?

---

## 8. Production Monitoring Dashboards

### Grafana JVM Dashboard

Import dashboard ID: **4701** (JVM Micrometer)

**Key Panels:**
- Heap/Non-Heap Memory
- GC Pause Time (p99)
- Thread States
- Class Loader
- CPU Usage

### Custom Queries for Debugging

```promql
# Thread pool backpressure indicator
(executor_queued_tasks / executor_pool_max_size) * 100

# Heap utilization percentage
(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100

# GC pressure (time spent in GC)
rate(jvm_gc_pause_seconds_sum[5m]) / rate(jvm_gc_pause_seconds_count[5m])

# Serialization conflict rate per minute
rate(ledger_serialization_conflicts[5m]) * 60
```

---

## 9. Quick Reference Commands

```bash
# Find ledger-service PID
PID=$(pgrep -f "ledger-service")

# CPU profiling (60s)
async-profiler/profiler.sh -d 60 -f cpu.html $PID

# Memory allocation profiling
async-profiler/profiler.sh -d 60 -e alloc -f alloc.html $PID

# Thread dump
jstack $PID > thread-dump.txt

# Heap dump
jmap -dump:live,format=b,file=heap.hprof $PID

# GC stats (live)
jstat -gc $PID 1000

# JVM info
jinfo $PID
```

---

## 10. Recommended Profiling Workflow

```
1. Identify Issue
   ↓
2. Check Prometheus Metrics (Grafana)
   ↓
3. Check Logs (structured logging)
   ↓
4. Capture Thread Dump (5 samples, 5s apart)
   ↓
5. If CPU issue → CPU profiling (async-profiler)
   ↓
6. If Memory issue → Heap dump (MAT analysis)
   ↓
7. If Lock contention → Lock profiling
   ↓
8. If GC issue → GC log analysis
   ↓
9. Apply Fix
   ↓
10. Load Test & Verify
```

---

## Tools Summary

| Tool | Purpose | Production Safe? |
|------|---------|-----------------|
| Async Profiler | CPU/Allocation/Lock profiling | ✅ Yes (< 1% overhead) |
| Eclipse MAT | Heap dump analysis | ✅ Yes (offline) |
| jstack | Thread dump capture | ✅ Yes (minimal overhead) |
| jmap | Heap dump capture | ⚠️ Caution (pauses JVM) |
| VisualVM | Real-time monitoring | ⚠️ Development only |
| Pyroscope | Continuous profiling | ✅ Yes (low overhead) |
| GCEasy | GC log analysis | ✅ Yes (offline) |

---

**Next Steps**: Start with Prometheus/Grafana dashboards, then drill down with profiling tools as needed.