package com.ledger.payments.exception;

/**
 * Exception thrown when Kafka publish operation fails.
 *
 * This exception is used to signal Resilience4j patterns (Circuit Breaker, Bulkhead)
 * that a failure occurred, allowing them to track failures and trigger fallback methods.
 *
 * IMPORTANT: Without this exception, CompletableFuture.handle() always returns success,
 * and Resilience4j patterns never see failures.
 */
public class KafkaPublishException extends RuntimeException {

    private final String idempotencyKey;
    private final String transactionId;

    public KafkaPublishException(String message, Throwable cause) {
        super(message, cause);
        this.idempotencyKey = null;
        this.transactionId = null;
    }

    public KafkaPublishException(String message, Throwable cause, String idempotencyKey, String transactionId) {
        super(message, cause);
        this.idempotencyKey = idempotencyKey;
        this.transactionId = transactionId;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getTransactionId() {
        return transactionId;
    }
}