package com.ledger.journal.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.model.IdempotencyRecord;
import com.ledger.journal.repository.IdempotencyRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
public class IdempotencyService {
    
    private final IdempotencyRepository idempotencyRepository;
    private final ObjectMapper objectMapper;
    
    /**
     * Check if request was already processed.
     * Returns cached response if found.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE, readOnly = true)
    public Optional<String> checkIdempotency(String idempotencyKey, String requestHash) {
        Optional<IdempotencyRecord> existing = idempotencyRepository.findByKey(idempotencyKey);
        
        if (existing.isEmpty()) {
            log.debug("No existing record for idempotency key: {}", idempotencyKey);
            return Optional.empty();
        }
        
        IdempotencyRecord record = existing.get();
        
        // Verify request hash matches
        if (!record.getRequestHash().equals(requestHash)) {
            log.warn("Request hash mismatch for idempotency key {}: expected={}, actual={}",
                    idempotencyKey, record.getRequestHash(), requestHash);
            throw new IllegalStateException("Idempotency key conflict: different request with same key");
        }
        
        // Return cached response if completed
        if ("COMPLETED".equals(record.getStatus())) {
            log.info("Returning cached response for idempotency key: {}", idempotencyKey);
            return Optional.of(record.getResponseJson());
        }
        
        // If still pending, return empty (will retry)
        log.info("Found pending request for idempotency key: {}", idempotencyKey);
        return Optional.empty();
    }
    
    /**
     * Register new idempotency record.
     * Returns false if key already exists.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    public boolean registerIdempotencyKey(String idempotencyKey, String requestHash) {
        log.debug("Registering idempotency key: {}", idempotencyKey);
        return idempotencyRepository.insert(idempotencyKey, requestHash);
    }
    
    /**
     * Mark request as completed with response.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    public void markCompleted(String idempotencyKey, Object response) {
        try {
            String responseJson = objectMapper.writeValueAsString(response);
            idempotencyRepository.updateStatus(idempotencyKey, "COMPLETED", responseJson);
            log.info("Marked idempotency key as completed: {}", idempotencyKey);
        } catch (Exception e) {
            log.error("Failed to serialize response", e);
            throw new RuntimeException("Failed to mark as completed", e);
        }
    }
    
    /**
     * Mark request as failed.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    public void markFailed(String idempotencyKey, String errorMessage) {
        String errorJson = String.format("{\"error\": \"%s\"}", errorMessage);
        idempotencyRepository.updateStatus(idempotencyKey, "FAILED", errorJson);
        log.info("Marked idempotency key as failed: {}", idempotencyKey);
    }
}
