FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

# Create directories for JFR recordings and heap dumps
RUN mkdir -p /app/jfr /app/heapdumps /app/logs

# Expect the JAR to be built on the host (mvn package)
ARG JAR_FILE=target/*-SNAPSHOT.jar
COPY ${JAR_FILE} app.jar
EXPOSE 8084

# JVM Configuration with JFR, GC Logging, and Production Monitoring
ENTRYPOINT ["java", \
    # Memory Settings
    "-Xms512m", \
    "-Xmx1024m", \
    "-XX:MaxMetaspaceSize=256m", \
    \
    # GC Settings (G1GC - recommended for production)
    "-XX:+UseG1GC", \
    "-XX:MaxGCPauseMillis=200", \
    "-XX:G1HeapRegionSize=16m", \
    "-XX:InitiatingHeapOccupancyPercent=45", \
    \
    # JFR (Java Flight Recorder) Configuration
    "-XX:StartFlightRecording=disk=true,dumponexit=true,filename=/app/jfr/balance-projection-recording.jfr,maxsize=250m,maxage=1h,settings=profile", \
    "-XX:FlightRecorderOptions=stackdepth=128", \
    \
    # GC Logging (for analysis)
    "-Xlog:gc*,gc+age=trace,safepoint:file=/app/logs/gc-balance-projection.log:time,uptime,level,tags:filecount=5,filesize=10m", \
    \
    # Heap Dump on OOM
    "-XX:+HeapDumpOnOutOfMemoryError", \
    "-XX:HeapDumpPath=/app/heapdumps/balance-projection-heap-dump.hprof", \
    \
    # JMX Configuration (for remote monitoring)
    "-Dcom.sun.management.jmxremote=true", \
    "-Dcom.sun.management.jmxremote.port=9993", \
    "-Dcom.sun.management.jmxremote.rmi.port=9993", \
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
