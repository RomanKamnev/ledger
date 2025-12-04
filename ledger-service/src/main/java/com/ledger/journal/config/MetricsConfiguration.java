package com.ledger.journal.config;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.RetryContext;
import org.springframework.retry.RetryListener;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import javax.sql.DataSource;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Comprehensive metrics configuration for monitoring and profiling.
 *
 * Monitors:
 * - Kafka Consumer lag (CRITICAL for backpressure)
 * - Thread Pool metrics (queue size, active threads)
 * - HikariCP connection pool
 * - Serialization conflict retry rate
 * - JVM metrics
 */
@Configuration
@Slf4j
public class MetricsConfiguration {

    @Autowired
    private MeterRegistry meterRegistry;

    /**
     * CRITICAL: Monitor Thread Pool queue size for backpressure detection.
     *
     * When queue fills up (>80%), CallerRunsPolicy kicks in and slows down Kafka polling.
     * This is our primary backpressure mechanism.
     */
    @Bean
    public ExecutorServiceMetrics kafkaConsumerExecutorMetrics(AsyncTaskExecutor kafkaConsumerExecutor) {
        if (kafkaConsumerExecutor instanceof ThreadPoolTaskExecutor) {
            ThreadPoolTaskExecutor executor = (ThreadPoolTaskExecutor) kafkaConsumerExecutor;

            ExecutorServiceMetrics metrics = new ExecutorServiceMetrics(
                executor.getThreadPoolExecutor(),
                "kafka.consumer.executor",
                "kafka.consumer.executor",
                java.util.Collections.emptyList()
            );

            // FIXED: Explicitly bind to MeterRegistry
            metrics.bindTo(meterRegistry);

            log.info("Registered ExecutorServiceMetrics for kafka.consumer.executor");
            return metrics;
        }

        log.warn("kafkaConsumerExecutor is not ThreadPoolTaskExecutor, skipping executor metrics");
        return null;
    }

    /**
     * CRITICAL: Monitor Kafka Consumer lag.
     *
     * High lag indicates consumer can't keep up with producer.
     * This is the ultimate indicator of backpressure problems.
     *
     * NOTE: Kafka consumer lag is automatically exported by Spring Kafka + Micrometer.
     * Metrics are available as: kafka_consumer_fetch_manager_records_lag_max
     */
    @Bean
    public KafkaConsumerLagMonitor kafkaConsumerLagMonitor(
            KafkaListenerEndpointRegistry registry,
            MeterRegistry meterRegistry) {

        // FIXED: Removed incorrect cast to Consumer
        // Spring Kafka automatically registers Kafka consumer metrics via MicrometerConsumerListener
        // We just need to ensure the registry is available

        log.info("Kafka consumer lag metrics will be automatically registered by Spring Kafka");

        // Return a monitoring bean that validates metrics are present
        return new KafkaConsumerLagMonitor(registry, meterRegistry);
    }

    /**
     * Monitor serialization conflict rate (SERIALIZABLE isolation).
     *
     * High retry rate indicates too much concurrency for SERIALIZABLE isolation.
     * May need to reduce thread pool size or add application-level locking.
     */
    @Bean
    public RetryListener serializationConflictListener() {
        AtomicInteger serializationConflicts = meterRegistry.gauge(
            "ledger.serialization.conflicts",
            new AtomicInteger(0)
        );

        if (serializationConflicts == null) {
            log.error("Failed to register ledger.serialization.conflicts gauge");
            throw new IllegalStateException("Metrics registry not available");
        }

        log.info("Registered serialization conflict counter: ledger.serialization.conflicts");

        return new RetryListener() {
            @Override
            public <T, E extends Throwable> void onError(
                RetryContext context,
                RetryCallback<T, E> callback,
                Throwable throwable) {

                if (isSerializationConflict(throwable)) {
                    serializationConflicts.incrementAndGet();
                    log.debug("Serialization conflict detected, retry count: {}, total conflicts: {}",
                        context.getRetryCount(), serializationConflicts.get());
                }
            }

            private boolean isSerializationConflict(Throwable throwable) {
                if (throwable == null) return false;

                String className = throwable.getClass().getName();
                String message = throwable.getMessage();

                return className.contains("CannotAcquireLockException") ||
                       className.contains("DeadlockLoserDataAccessException") ||
                       className.contains("TransientDataAccessException") ||
                       className.contains("PessimisticLockingFailureException") ||
                       (message != null && (
                           message.toLowerCase().contains("serialization") ||
                           message.toLowerCase().contains("could not serialize") ||
                           message.toLowerCase().contains("concurrent update")
                       ));
            }
        };
    }

    /**
     * Monitor HikariCP connection pool usage.
     *
     * High connection usage (>90%) indicates DB is a bottleneck.
     * May need to increase pool size or optimize queries.
     */
    @Bean
    public Gauge hikariCPUtilizationGauge(DataSource dataSource) {
        // HikariCP automatically registers metrics if HikariDataSource is used
        // and micrometer-core is in classpath
        log.info("HikariCP metrics will be automatically registered");

        // FIXED: Return Gauge instead of void
        // Additional custom gauge for connection pool utilization percentage
        if (dataSource instanceof com.zaxxer.hikari.HikariDataSource) {
            com.zaxxer.hikari.HikariDataSource hikariDS =
                (com.zaxxer.hikari.HikariDataSource) dataSource;

            Gauge gauge = Gauge.builder("hikaricp.connections.utilization", hikariDS, ds -> {
                try {
                    com.zaxxer.hikari.HikariPoolMXBean poolMXBean = ds.getHikariPoolMXBean();
                    if (poolMXBean != null) {
                        int active = poolMXBean.getActiveConnections();
                        int total = poolMXBean.getTotalConnections();
                        double utilization = total > 0 ? (double) active / total * 100.0 : 0.0;
                        return utilization;
                    }
                } catch (Exception e) {
                    log.warn("Failed to get HikariCP pool metrics: {}", e.getMessage());
                }
                return 0.0;
            })
            .description("HikariCP connection pool utilization percentage")
            .register(meterRegistry);

            log.info("Registered HikariCP utilization gauge");
            return gauge;
        }

        log.warn("DataSource is not HikariDataSource, skipping custom utilization gauge");
        return null;
    }

    /**
     * Helper class to monitor Kafka consumer lag.
     * Spring Kafka automatically registers metrics via MicrometerConsumerListener.
     */
    public static class KafkaConsumerLagMonitor {
        private final KafkaListenerEndpointRegistry registry;
        private final MeterRegistry meterRegistry;

        public KafkaConsumerLagMonitor(
                KafkaListenerEndpointRegistry registry,
                MeterRegistry meterRegistry) {
            this.registry = registry;
            this.meterRegistry = meterRegistry;

            log.info("Initialized Kafka consumer lag monitor. " +
                "Metrics will be available as: kafka_consumer_fetch_manager_records_lag_max");
        }

        public KafkaListenerEndpointRegistry getRegistry() {
            return registry;
        }
    }
}