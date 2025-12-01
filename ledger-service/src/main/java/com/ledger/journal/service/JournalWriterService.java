package com.ledger.journal.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.model.TransferCommand;
import com.ledger.journal.repository.JournalRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
@Slf4j
public class JournalWriterService {
    
    private static final String LEDGER_POSTED_TOPIC = "ledger.posted";
    private static final int MAX_RETRIES = 3;
    
    private final JournalRepository journalRepository;
    private final IdempotencyService idempotencyService;
    private final KafkaTemplate<String, Map<String, Object>> kafkaTemplate;
    private final ObjectMapper objectMapper;
    
    private final Counter journalEntriesCounter;
    private final Counter idempotencyHitsCounter;
    private final Counter retriesCounter;
    private final Timer journalWriteTimer;
    
    public JournalWriterService(
            JournalRepository journalRepository,
            IdempotencyService idempotencyService,
            KafkaTemplate<String, Map<String, Object>> kafkaTemplate,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.journalRepository = journalRepository;
        this.idempotencyService = idempotencyService;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        
        this.journalEntriesCounter = Counter.builder("ledger.journal.entries")
                .description("Total journal entries written")
                .register(meterRegistry);
        this.idempotencyHitsCounter = Counter.builder("ledger.idempotency.hits")
                .description("Number of idempotent duplicate requests")
                .register(meterRegistry);
        this.retriesCounter = Counter.builder("ledger.retries")
                .description("Number of retries due to serialization conflicts")
                .register(meterRegistry);
        this.journalWriteTimer = Timer.builder("ledger.journal.write.time")
                .description("Time to write journal entry")
                .register(meterRegistry);
    }
    
    /**
     * Process transfer command with idempotency and retry logic.
     * Implements double-entry bookkeeping with SERIALIZABLE isolation.
     */
    public void processTransferCommand(TransferCommand command) {
        log.info("Processing transfer command: transactionId={}, idempotencyKey={}",
                command.getTransactionId(), command.getIdempotencyKey());
        
        // Check idempotency first
        Optional<String> cachedResponse = idempotencyService.checkIdempotency(
                command.getIdempotencyKey(), 
                command.getRequestHash());
        
        if (cachedResponse.isPresent()) {
            log.info("Duplicate request detected, skipping: {}", command.getIdempotencyKey());
            idempotencyHitsCounter.increment();
            return;
        }
        
        // Try to register idempotency key
        if (!idempotencyService.registerIdempotencyKey(
                command.getIdempotencyKey(), 
                command.getRequestHash())) {
            log.warn("Failed to register idempotency key (race condition), will retry check");
            // Another process might be processing this, check again
            cachedResponse = idempotencyService.checkIdempotency(
                    command.getIdempotencyKey(), 
                    command.getRequestHash());
            if (cachedResponse.isPresent()) {
                idempotencyHitsCounter.increment();
                return;
            }
        }
        
        // Process with retry logic for serialization conflicts
        int attempt = 0;
        while (attempt < MAX_RETRIES) {
            try {
                attempt++;
                writeJournalEntryWithRetry(command);
                return;
            } catch (org.springframework.dao.CannotAcquireLockException | 
                     org.springframework.dao.DeadlockLoserDataAccessException e) {
                log.warn("Serialization conflict on attempt {}/{}: {}", 
                        attempt, MAX_RETRIES, e.getMessage());
                retriesCounter.increment();
                
                if (attempt >= MAX_RETRIES) {
                    log.error("Max retries exceeded for transaction: {}", 
                            command.getTransactionId());
                    idempotencyService.markFailed(command.getIdempotencyKey(), 
                            "Max retries exceeded due to serialization conflicts");
                    throw new RuntimeException("Failed to write journal entry after retries", e);
                }
                
                // Exponential backoff
                try {
                    Thread.sleep(100L * attempt);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted during retry backoff", ie);
                }
            } catch (Exception e) {
                log.error("Unexpected error processing transfer command", e);
                idempotencyService.markFailed(command.getIdempotencyKey(), e.getMessage());
                throw e;
            }
        }
    }
    
    /**
     * Write journal entry with SERIALIZABLE isolation and publish event.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    protected void writeJournalEntryWithRetry(TransferCommand command) {
        Timer.Sample sample = Timer.start();
        
        try {
            UUID transactionId = UUID.fromString(command.getTransactionId());
            
            // Write double-entry to journal
            long[] offsets = journalRepository.insertDoubleEntry(
                    transactionId,
                    command.getIdempotencyKey(),
                    command.getRequestHash(),
                    command.getFromAccount(),  // DEBIT
                    command.getToAccount(),    // CREDIT
                    command.getAmount().toString(),
                    command.getCurrency(),
                    command.getDescription());
            
            journalEntriesCounter.increment(2); // Two entries for double-entry
            
            log.info("Journal entries written: debitOffset={}, creditOffset={}, transactionId={}",
                    offsets[0], offsets[1], transactionId);
            
            // Create response
            Map<String, Object> response = new HashMap<>();
            response.put("transaction_id", transactionId.toString());
            response.put("debit_offset", offsets[0]);
            response.put("credit_offset", offsets[1]);
            response.put("status", "POSTED");
            
            // Mark as completed
            idempotencyService.markCompleted(command.getIdempotencyKey(), response);
            
            // Publish event
            publishLedgerPostedEvent(command, offsets);
            
            sample.stop(journalWriteTimer);
            
        } catch (Exception e) {
            log.error("Error writing journal entry", e);
            throw e;
        }
    }
    
    private void publishLedgerPostedEvent(TransferCommand command, long[] offsets) {
        Map<String, Object> event = new HashMap<>();
        event.put("transaction_id", command.getTransactionId());
        event.put("idempotency_key", command.getIdempotencyKey());
        event.put("from_account", command.getFromAccount());
        event.put("to_account", command.getToAccount());
        event.put("amount", command.getAmount());
        event.put("currency", command.getCurrency());
        event.put("debit_offset", offsets[0]);
        event.put("credit_offset", offsets[1]);
        event.put("status", "POSTED");
        event.put("posted_at", System.currentTimeMillis());
        
        kafkaTemplate.send(LEDGER_POSTED_TOPIC, command.getTransactionId(), event);
        log.info("Published ledger.posted event for transaction: {}", command.getTransactionId());
    }
}
