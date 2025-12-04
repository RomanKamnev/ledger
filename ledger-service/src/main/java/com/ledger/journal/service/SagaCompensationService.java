package com.ledger.journal.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.repository.JournalRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * SAGA Compensation Service
 * Handles compensating transactions for failed distributed transactions.
 * Implements choreography-based SAGA pattern.
 */
@Service
@Slf4j
public class SagaCompensationService {
    
    private static final String COMPENSATION_TOPIC = "ledger.compensation";
    
    private final JdbcTemplate jdbcTemplate;
    private final JournalRepository journalRepository;
    private final IdempotencyService idempotencyService;
    private final OutboxService outboxService;
    private final ObjectMapper objectMapper;
    
    private final Counter compensationsCounter;
    private final Counter compensationFailuresCounter;
    
    public SagaCompensationService(
            JdbcTemplate jdbcTemplate,
            JournalRepository journalRepository,
            IdempotencyService idempotencyService,
            OutboxService outboxService,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.jdbcTemplate = jdbcTemplate;
        this.journalRepository = journalRepository;
        this.idempotencyService = idempotencyService;
        this.outboxService = outboxService;
        this.objectMapper = objectMapper;
        
        this.compensationsCounter = Counter.builder("saga.compensations")
                .description("Number of compensation transactions")
                .register(meterRegistry);
        this.compensationFailuresCounter = Counter.builder("saga.compensation.failures")
                .description("Number of failed compensations")
                .register(meterRegistry);
    }
    
    /**
     * Compensate a transfer by creating reverse entries in the journal.
     * This effectively rolls back the original transaction.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    public void compensateTransfer(
            String sagaId,
            String originalTransactionId,
            String idempotencyKey,
            String fromAccount,
            String toAccount,
            String amount,
            String currency,
            String reason) {

        log.info("Starting compensation for SAGA {}: originalTx={}, reason={}",
                sagaId, originalTransactionId, reason);

        try {
            // Create compensation transaction ID
            UUID compensationTxId = UUID.randomUUID();
            String compensationIdempotencyKey = "COMP_" + idempotencyKey;

            // Calculate deterministic hash based on compensation payload (not reason!)
            // Reason is human-readable text that can vary; hash must be deterministic
            String compensationHash = calculateCompensationHash(
                    sagaId, originalTransactionId, fromAccount, toAccount, amount, currency);

            // Check if already compensated (idempotency)
            var cachedResponse = idempotencyService.checkIdempotency(
                    compensationIdempotencyKey, compensationHash);
            if (cachedResponse.isPresent()) {
                log.info("Compensation already executed: {}", compensationIdempotencyKey);
                return;
            }

            // Try to register compensation atomically
            if (!idempotencyService.registerIdempotencyKey(compensationIdempotencyKey, compensationHash)) {
                // Compensation key already exists - need to check its status
                log.warn("Compensation key already registered, checking status: {}", compensationIdempotencyKey);

                // Wait briefly for first compensation to complete
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }

                // Check status of existing compensation
                cachedResponse = idempotencyService.checkIdempotency(
                        compensationIdempotencyKey, compensationHash);

                if (cachedResponse.isPresent()) {
                    // Compensation completed successfully - return cached result
                    log.info("First compensation completed successfully, returning cached result");
                    return;
                }

                // cachedResponse is empty - this means status is PENDING or FAILED
                // We need to check which one to decide whether to retry
                String status = idempotencyService.getStatus(compensationIdempotencyKey);

                if ("FAILED".equals(status)) {
                    // First compensation attempt failed - we should retry
                    // Clear the failed record and proceed with retry
                    log.warn("First compensation failed, clearing failed record and retrying");
                    idempotencyService.clearFailedKey(compensationIdempotencyKey);
                    // Fall through to retry logic below
                } else if ("PENDING".equals(status)) {
                    // First compensation still in progress - this is a duplicate in-flight request
                    // Do NOT proceed to avoid double-compensation
                    log.warn("First compensation still pending, skipping duplicate in-flight request");
                    return;
                } else {
                    // Unknown status - should not happen, but log and skip
                    log.error("Unknown compensation status: {}, skipping", status);
                    return;
                }
            }

            // Register compensation in SAGA state
            registerSagaCompensation(sagaId, originalTransactionId, compensationTxId.toString(), reason);
            
            // Create reverse journal entries
            // Original: DEBIT fromAccount, CREDIT toAccount
            // Compensation: DEBIT toAccount, CREDIT fromAccount (reverse!)
            long[] offsets = journalRepository.insertDoubleEntry(
                    compensationTxId,
                    compensationIdempotencyKey,
                    reason,
                    toAccount,      // DEBIT (was credited in original)
                    fromAccount,    // CREDIT (was debited in original)
                    amount,
                    currency,
                    "COMPENSATION: " + reason);
            
            // Log compensation
            logCompensation(
                    sagaId,
                    originalTransactionId,
                    compensationTxId.toString(),
                    offsets[0],
                    offsets[1],
                    "COMPLETED");
            
            compensationsCounter.increment();
            
            log.info("Compensation completed: sagaId={}, compensationTx={}, offsets=[{}, {}]",
                    sagaId, compensationTxId, offsets[0], offsets[1]);

            // Mark idempotency as completed
            Map<String, Object> response = new HashMap<>();
            response.put("saga_id", sagaId);
            response.put("compensation_tx_id", compensationTxId.toString());
            response.put("status", "COMPENSATED");
            idempotencyService.markCompleted(compensationIdempotencyKey, response);

            // Publish compensation event to outbox (within same transaction)
            publishCompensationEventToOutbox(sagaId, compensationTxId.toString(), originalTransactionId,
                    fromAccount, toAccount, amount, currency, offsets, compensationIdempotencyKey);
            
        } catch (Exception e) {
            log.error("Compensation failed for SAGA {}: {}", sagaId, e.getMessage(), e);
            compensationFailuresCounter.increment();

            // Mark idempotency as failed to prevent record from staying in PENDING forever
            String compensationIdempotencyKey = "COMP_" + idempotencyKey;
            try {
                idempotencyService.markFailed(compensationIdempotencyKey, e.getMessage());
            } catch (Exception markFailedException) {
                log.error("Failed to mark compensation as failed: {}", markFailedException.getMessage());
            }

            logCompensation(
                    sagaId,
                    originalTransactionId,
                    null,
                    null,
                    null,
                    "FAILED");

            throw new RuntimeException("Compensation failed", e);
        }
    }
    
    private void registerSagaCompensation(
            String sagaId,
            String originalTransactionId,
            String compensationTxId,
            String reason) {
        
        String sql = """
            INSERT INTO saga_state (saga_id, idempotency_key, transaction_id, state, steps_completed, compensation_required, created_at, updated_at)
            VALUES (?::uuid, ?, ?::uuid, 'COMPENSATING', '[]'::jsonb, true, ?, ?)
            ON CONFLICT (saga_id) DO UPDATE
            SET state = 'COMPENSATING',
                compensation_required = true,
                updated_at = ?
            """;
        
        Instant now = Instant.now();
        jdbcTemplate.update(sql,
                sagaId,
                "COMP_" + originalTransactionId,
                compensationTxId,
                Timestamp.from(now),
                Timestamp.from(now),
                Timestamp.from(now));
    }
    
    private void logCompensation(
            String sagaId,
            String originalTransactionId,
            String compensationTxId,
            Long debitOffset,
            Long creditOffset,
            String status) {
        
        String sql = """
            INSERT INTO compensation_log (saga_id, transaction_id, compensation_type, original_entry_offset, compensating_entry_offset, status, created_at)
            VALUES (?::uuid, ?::uuid, 'REVERSE_TRANSFER', ?, ?, ?, ?)
            """;
        
        jdbcTemplate.update(sql,
                sagaId,
                compensationTxId != null ? compensationTxId : originalTransactionId,
                debitOffset,
                creditOffset,
                status,
                Timestamp.from(Instant.now()));
    }
    
    /**
     * Publish compensation event to outbox table (Transactional Outbox Pattern).
     * Event will be published to Kafka by Debezium CDC.
     */
    private void publishCompensationEventToOutbox(
            String sagaId,
            String compensationTxId,
            String originalTxId,
            String fromAccount,
            String toAccount,
            String amount,
            String currency,
            long[] offsets,
            String compensationIdempotencyKey) {

        Map<String, Object> event = new HashMap<>();
        event.put("saga_id", sagaId);
        event.put("compensation_tx_id", compensationTxId);
        event.put("original_tx_id", originalTxId);
        event.put("from_account", fromAccount);
        event.put("to_account", toAccount);
        event.put("amount", amount);
        event.put("currency", currency);
        event.put("debit_offset", offsets[0]);
        event.put("credit_offset", offsets[1]);
        event.put("status", "COMPENSATED");
        event.put("compensated_at", System.currentTimeMillis());

        // Publish to outbox within same transaction
        outboxService.publishEvent(
                "SAGA_COMPENSATION",                // aggregateType
                sagaId,                             // aggregateId
                "SagaCompensated",                  // eventType
                COMPENSATION_TOPIC,                 // topic
                sagaId,                             // kafkaKey (for partitioning)
                event,                              // payload
                compensationIdempotencyKey          // idempotencyKey
        );

        log.info("Published compensation event to outbox for SAGA: {}", sagaId);
    }

    /**
     * Calculate deterministic hash for compensation based on actual payload.
     * This ensures that the same compensation request (regardless of reason text)
     * produces the same hash.
     */
    private String calculateCompensationHash(
            String sagaId,
            String originalTransactionId,
            String fromAccount,
            String toAccount,
            String amount,
            String currency) {
        try {
            String payload = String.format("%s:%s:%s:%s:%s:%s",
                    sagaId,
                    originalTransactionId,
                    fromAccount,
                    toAccount,
                    amount,
                    currency);

            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(hash);
        } catch (Exception e) {
            throw new RuntimeException("Failed to calculate compensation hash", e);
        }
    }
}
