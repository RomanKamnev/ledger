FROM flink:1.18.0-scala_2.12-java17

# Create directories for checkpoints and logs
RUN mkdir -p /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/logs

# Copy the Flink job JAR
ARG JAR_FILE=target/flink-cdc-pipeline-1.0.0-SNAPSHOT.jar
COPY ${JAR_FILE} /opt/flink/usrlib/flink-cdc-pipeline.jar

# Set working directory
WORKDIR /opt/flink

# The entrypoint is inherited from the base flink image
# For JobManager: /docker-entrypoint.sh jobmanager
# For TaskManager: /docker-entrypoint.sh taskmanager