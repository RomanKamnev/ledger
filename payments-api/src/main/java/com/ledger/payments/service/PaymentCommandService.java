package com.ledger.payments.service;

import com.ledger.payments.exception.KafkaPublishException;
import com.ledger.payments.model.TransferCommand;
import com.ledger.payments.model.TransferRequest;
import com.ledger.payments.model.TransferResponse;
import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
public class PaymentCommandService {
    
    private static final String TRANSFER_COMMAND_TOPIC = "payments.transfer.command";
    
    private final KafkaTemplate<String, TransferCommand> kafkaTemplate;
    private final Counter commandsSentCounter;
    private final Counter commandsFailedCounter;
    
    public PaymentCommandService(
            KafkaTemplate<String, TransferCommand> kafkaTemplate,
            MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.commandsSentCounter = Counter.builder("payments.commands.sent")
                .description("Number of payment commands sent")
                .register(meterRegistry);
        this.commandsFailedCounter = Counter.builder("payments.commands.failed")
                .description("Number of payment commands failed")
                .register(meterRegistry);
    }
    
    /**
     * Send transfer command to Kafka with resilience patterns.
     *
     * CRITICAL FIX: Throws exceptions on failure instead of returning TransferResponse("FAILED").
     * This allows Resilience4j (@CircuitBreaker, @Bulkhead) to see real failures
     * and trigger fallback methods.
     *
     * Circuit Breaker: Opens after 50% failures in 10 requests, closes after 30s
     * Bulkhead: Limits to 10 concurrent operations
     * Fallback: Returns SERVICE_UNAVAILABLE when circuit is open
     */
    @CircuitBreaker(name = "kafka-producer", fallbackMethod = "fallbackSendCommand")
    @Bulkhead(name = "payment-operations")
    public CompletableFuture<TransferResponse> sendTransferCommand(TransferRequest request) {
        // Generate unique command ID
        String commandId = UUID.randomUUID().toString();

        // CRITICAL FIX: Generate deterministic transaction ID from idempotency key
        // This ensures retry requests with the same idempotency_key get the same transactionId
        String transactionId = generateDeterministicTransactionId(request.getIdempotencyKey());

        // Create command
        TransferCommand command = TransferCommand.builder()
                .commandId(commandId)
                .idempotencyKey(request.getIdempotencyKey())
                .transactionId(transactionId)
                .fromAccount(request.getFromAccount())
                .toAccount(request.getToAccount())
                .amount(request.getAmount())
                .currency(request.getCurrency())
                .description(request.getDescription())
                .requestedAt(Instant.now())
                .requestHash(calculateRequestHash(request))
                .build();

        log.info("Sending transfer command: commandId={}, transactionId={}, idempotencyKey={}",
                commandId, transactionId, request.getIdempotencyKey());

        CompletableFuture<SendResult<String, TransferCommand>> future;
        try {
            future = kafkaTemplate.send(TRANSFER_COMMAND_TOPIC, request.getIdempotencyKey(), command);
        } catch (Exception sendException) {
            log.error("Failed to enqueue transfer command: {}", sendException.getMessage(), sendException);
            commandsFailedCounter.increment();
            CompletableFuture<TransferResponse> failed = new CompletableFuture<>();
            failed.completeExceptionally(new KafkaPublishException(
                    "Failed to send command to Kafka: " + sendException.getMessage(),
                    sendException,
                    request.getIdempotencyKey(),
                    transactionId));
            return failed;
        }

        // CRITICAL: Use thenApply/exceptionally instead of handle()
        // This ensures exceptions are propagated to Resilience4j
        return future.thenApply(result -> {
            log.info("Transfer command sent successfully: partition={}, offset={}",
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            commandsSentCounter.increment();
            return TransferResponse.builder()
                    .transactionId(transactionId)
                    .idempotencyKey(request.getIdempotencyKey())
                    .status("ACCEPTED")
                    .message("Transfer command accepted")
                    .build();
        }).exceptionally(ex -> {
            // CRITICAL: Throw exception instead of returning error response
            // This allows Circuit Breaker to see the failure
            log.error("Failed to send transfer command: {}", ex.getMessage(), ex);
            commandsFailedCounter.increment();
            throw new KafkaPublishException(
                    "Failed to send command to Kafka: " + ex.getMessage(),
                    ex,
                    request.getIdempotencyKey(),
                    transactionId
            );
        });
    }

    /**
     * Fallback method when Circuit Breaker is OPEN or Bulkhead is FULL.
     * Returns SERVICE_UNAVAILABLE to client for immediate retry.
     *
     * This method is now properly called because sendTransferCommand throws exceptions
     * on failure, allowing Resilience4j to detect failures.
     */
    private CompletableFuture<TransferResponse> fallbackSendCommand(
            TransferRequest request,
            Exception ex) {

        log.error("Circuit breaker OPEN or Bulkhead FULL, rejecting request: idempotencyKey={}, error={}",
                request.getIdempotencyKey(), ex.getMessage());

        commandsFailedCounter.increment();

        // Extract transactionId from exception if available
        String transactionId = null;
        if (ex instanceof KafkaPublishException kafkaEx) {
            transactionId = kafkaEx.getTransactionId();
        }

        return CompletableFuture.completedFuture(
                TransferResponse.builder()
                        .transactionId(transactionId)
                        .idempotencyKey(request.getIdempotencyKey())
                        .status("SERVICE_UNAVAILABLE")
                        .message("Payment service temporarily unavailable. Please retry in 30 seconds.")
                        .build()
        );
    }
    
    /**
     * Generate deterministic transaction ID from idempotency key.
     *
     * CRITICAL FIX: Uses UUID v5 (SHA-1 namespace) to generate a deterministic UUID
     * from the idempotency key. This ensures:
     * 1. Same idempotency_key always produces the same transactionId
     * 2. Retry requests don't create phantom transactions in ledger
     * 3. Client receives consistent transactionId across retries
     *
     * UUID v5 format: namespace-based UUID using SHA-1
     */
    private String generateDeterministicTransactionId(String idempotencyKey) {
        UUID namespace = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
        byte[] source = (namespace.toString() + ":" + idempotencyKey)
                .getBytes(StandardCharsets.UTF_8);
        return UUID.nameUUIDFromBytes(source).toString();
    }

    private String calculateRequestHash(TransferRequest request) {
        try {
            String payload = String.format("%s:%s:%s:%s:%s",
                    request.getFromAccount(),
                    request.getToAccount(),
                    request.getAmount(),
                    request.getCurrency(),
                    request.getIdempotencyKey());

            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(payload.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (Exception e) {
            throw new RuntimeException("Failed to calculate request hash", e);
        }
    }
}
