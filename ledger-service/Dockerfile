FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

# Create directories for JFR recordings and heap dumps
RUN mkdir -p /app/jfr /app/heapdumps /app/logs

# Expect the JAR to be built on the host (mvn package)
ARG JAR_FILE=target/*-SNAPSHOT.jar
COPY ${JAR_FILE} app.jar
EXPOSE 8082

# JVM Configuration with JFR, GC Logging, and Production Monitoring
ENTRYPOINT ["java", \
    # Memory Settings (larger for main service)
    "-Xms1024m", \
    "-Xmx2048m", \
    "-XX:MaxMetaspaceSize=512m", \
    \
    # GC Settings (G1GC - recommended for production)
    "-XX:+UseG1GC", \
    "-XX:MaxGCPauseMillis=200", \
    "-XX:G1HeapRegionSize=16m", \
    "-XX:InitiatingHeapOccupancyPercent=45", \
    \
    # JFR (Java Flight Recorder) Configuration
    "-XX:StartFlightRecording=disk=true,dumponexit=true,filename=/app/jfr/ledger-service-recording.jfr,maxsize=500m,maxage=2h,settings=profile", \
    "-XX:FlightRecorderOptions=stackdepth=128", \
    \
    # GC Logging (for analysis)
    "-Xlog:gc*,gc+age=trace,safepoint:file=/app/logs/gc-ledger-service.log:time,uptime,level,tags:filecount=5,filesize=10m", \
    \
    # Heap Dump on OOM
    "-XX:+HeapDumpOnOutOfMemoryError", \
    "-XX:HeapDumpPath=/app/heapdumps/ledger-service-heap-dump.hprof", \
    \
    # JMX Configuration (for remote monitoring)
    "-Dcom.sun.management.jmxremote=true", \
    "-Dcom.sun.management.jmxremote.port=9992", \
    "-Dcom.sun.management.jmxremote.rmi.port=9992", \
    "-Dcom.sun.management.jmxremote.authenticate=false", \
    "-Dcom.sun.management.jmxremote.ssl=false", \
    "-Djava.rmi.server.hostname=localhost", \
    \
    # Performance and Diagnostics
    "-XX:+UnlockDiagnosticVMOptions", \
    "-XX:+DebugNonSafepoints", \
    "-XX:+PrintFlagsFinal", \
    \
    # Application JAR
    "-jar", "app.jar"]
