package com.ledger.payments.service;

import com.fasterxml.jackson.databind.ObjectMapper;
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
    private final ObjectMapper objectMapper;
    private final Counter commandsSentCounter;
    private final Counter commandsFailedCounter;
    
    public PaymentCommandService(
            KafkaTemplate<String, TransferCommand> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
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
     * Circuit Breaker: Opens after 50% failures in 10 requests, closes after 30s
     * Bulkhead: Limits to 50 concurrent operations
     * Fallback: Returns SERVICE_UNAVAILABLE when circuit is open
     */
    @CircuitBreaker(name = "kafka-producer", fallbackMethod = "fallbackSendCommand")
    @Bulkhead(name = "payment-operations")
    public CompletableFuture<TransferResponse> sendTransferCommand(TransferRequest request) {
        try {
            // Generate unique IDs
            String commandId = UUID.randomUUID().toString();
            String transactionId = UUID.randomUUID().toString();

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

            // Send to Kafka
            CompletableFuture<SendResult<String, TransferCommand>> future =
                    kafkaTemplate.send(TRANSFER_COMMAND_TOPIC, request.getIdempotencyKey(), command);

            return future.handle((result, ex) -> {
                if (ex != null) {
                    log.error("Failed to send transfer command: {}", ex.getMessage(), ex);
                    commandsFailedCounter.increment();
                    return TransferResponse.builder()
                            .transactionId(transactionId)
                            .idempotencyKey(request.getIdempotencyKey())
                            .status("FAILED")
                            .message("Failed to send command: " + ex.getMessage())
                            .build();
                } else {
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
                }
            });

        } catch (Exception e) {
            log.error("Error processing transfer request: {}", e.getMessage(), e);
            commandsFailedCounter.increment();
            return CompletableFuture.completedFuture(
                    TransferResponse.builder()
                            .idempotencyKey(request.getIdempotencyKey())
                            .status("ERROR")
                            .message("Internal error: " + e.getMessage())
                            .build()
            );
        }
    }

    /**
     * Fallback method when Circuit Breaker is OPEN.
     * Returns SERVICE_UNAVAILABLE to client for immediate retry.
     */
    private CompletableFuture<TransferResponse> fallbackSendCommand(
            TransferRequest request,
            Exception ex) {

        log.error("Circuit breaker OPEN or Bulkhead FULL, rejecting request: idempotencyKey={}, error={}",
                request.getIdempotencyKey(), ex.getMessage());

        commandsFailedCounter.increment();

        return CompletableFuture.completedFuture(
                TransferResponse.builder()
                        .idempotencyKey(request.getIdempotencyKey())
                        .status("SERVICE_UNAVAILABLE")
                        .message("Payment service temporarily unavailable. Please retry in 30 seconds.")
                        .build()
        );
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
