package com.ledger.journal.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.repository.JournalRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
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
    private final KafkaTemplate<String, Map<String, Object>> kafkaTemplate;
    private final ObjectMapper objectMapper;
    
    private final Counter compensationsCounter;
    private final Counter compensationFailuresCounter;
    
    public SagaCompensationService(
            JdbcTemplate jdbcTemplate,
            JournalRepository journalRepository,
            IdempotencyService idempotencyService,
            KafkaTemplate<String, Map<String, Object>> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.jdbcTemplate = jdbcTemplate;
        this.journalRepository = journalRepository;
        this.idempotencyService = idempotencyService;
        this.kafkaTemplate = kafkaTemplate;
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
            
            // Register compensation in SAGA state
            registerSagaCompensation(sagaId, originalTransactionId, compensationTxId.toString(), reason);
            
            // Check if already compensated (idempotency)
            if (idempotencyService.checkIdempotency(compensationIdempotencyKey, reason).isPresent()) {
                log.info("Compensation already executed: {}", compensationIdempotencyKey);
                return;
            }
            
            idempotencyService.registerIdempotencyKey(compensationIdempotencyKey, reason);
            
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
            
            // Publish compensation event
            publishCompensationEvent(sagaId, compensationTxId.toString(), originalTransactionId, 
                    fromAccount, toAccount, amount, currency, offsets);
            
            // Mark idempotency as completed
            Map<String, Object> response = new HashMap<>();
            response.put("saga_id", sagaId);
            response.put("compensation_tx_id", compensationTxId.toString());
            response.put("status", "COMPENSATED");
            idempotencyService.markCompleted(compensationIdempotencyKey, response);
            
        } catch (Exception e) {
            log.error("Compensation failed for SAGA {}: {}", sagaId, e.getMessage(), e);
            compensationFailuresCounter.increment();
            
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
    
    private void publishCompensationEvent(
            String sagaId,
            String compensationTxId,
            String originalTxId,
            String fromAccount,
            String toAccount,
            String amount,
            String currency,
            long[] offsets) {
        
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
        
        kafkaTemplate.send(COMPENSATION_TOPIC, sagaId, event);
        log.info("Published compensation event for SAGA: {}", sagaId);
    }
}
