package com.ledger.journal.repository;

import com.ledger.journal.model.EntryType;
import com.ledger.journal.model.JournalEntry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
@Slf4j
public class JournalRepository {
    
    private final JdbcTemplate jdbcTemplate;
    
    /**
     * Insert journal entry with SERIALIZABLE isolation level.
     * This ensures gap-free offset generation and prevents phantom reads.
     * 
     * CRITICAL: Uses explicit sequence for offset to ensure no gaps.
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    public Long insertEntry(JournalEntry entry) {
        String sql = """
            INSERT INTO ledger_journal (
                transaction_id, idempotency_key, request_hash,
                account_id, entry_type, amount, currency,
                description, metadata, created_at
            ) VALUES (?, ?, ?, ?, ?::VARCHAR, ?, ?, ?, ?::jsonb, ?)
            RETURNING offset
            """;
        
        Instant now = Instant.now();
        
        return jdbcTemplate.queryForObject(sql, Long.class,
                entry.getTransactionId(),
                entry.getIdempotencyKey(),
                entry.getRequestHash(),
                entry.getAccountId(),
                entry.getEntryType().name(),
                entry.getAmount(),
                entry.getCurrency(),
                entry.getDescription(),
                entry.getMetadata() != null ? entry.getMetadata() : "{}",
                Timestamp.from(now));
    }
    
    /**
     * Insert double-entry transaction in a single atomic operation.
     * Ensures both debit and credit entries are written together.
     * 
     * @return Array of two offsets: [debit_offset, credit_offset]
     */
    @Transactional(isolation = Isolation.SERIALIZABLE)
    public long[] insertDoubleEntry(
            UUID transactionId,
            String idempotencyKey,
            String requestHash,
            String debitAccount,
            String creditAccount,
            String amount,
            String currency,
            String description) {
        
        // Insert DEBIT entry
        JournalEntry debitEntry = JournalEntry.builder()
                .transactionId(transactionId)
                .idempotencyKey(idempotencyKey)
                .requestHash(requestHash)
                .accountId(debitAccount)
                .entryType(EntryType.DEBIT)
                .amount(new java.math.BigDecimal(amount))
                .currency(currency)
                .description(description)
                .build();
        
        long debitOffset = insertEntry(debitEntry);
        log.info("Inserted DEBIT entry: offset={}, account={}, amount={}", 
                debitOffset, debitAccount, amount);
        
        // Insert CREDIT entry
        JournalEntry creditEntry = JournalEntry.builder()
                .transactionId(transactionId)
                .idempotencyKey(idempotencyKey)
                .requestHash(requestHash)
                .accountId(creditAccount)
                .entryType(EntryType.CREDIT)
                .amount(new java.math.BigDecimal(amount))
                .currency(currency)
                .description(description)
                .build();
        
        long creditOffset = insertEntry(creditEntry);
        log.info("Inserted CREDIT entry: offset={}, account={}, amount={}", 
                creditOffset, creditAccount, amount);
        
        return new long[]{debitOffset, creditOffset};
    }
    
    /**
     * Check if entries exist for given idempotency key
     */
    public boolean existsByIdempotencyKey(String idempotencyKey) {
        String sql = "SELECT COUNT(*) FROM ledger_journal WHERE idempotency_key = ?";
        Integer count = jdbcTemplate.queryForObject(sql, Integer.class, idempotencyKey);
        return count != null && count > 0;
    }
}
