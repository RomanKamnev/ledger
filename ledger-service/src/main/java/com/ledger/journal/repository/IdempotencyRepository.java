package com.ledger.journal.repository;

import com.ledger.journal.model.IdempotencyRecord;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;

@Repository
@RequiredArgsConstructor
@Slf4j
public class IdempotencyRepository {
    
    private final JdbcTemplate jdbcTemplate;
    
    public Optional<IdempotencyRecord> findByKey(String idempotencyKey) {
        String sql = """
            SELECT idempotency_key, request_hash, response_json, status, created_at, updated_at
            FROM idempotency_store
            WHERE idempotency_key = ?
            """;
        
        return jdbcTemplate.query(sql, rs -> {
            if (rs.next()) {
                return Optional.of(IdempotencyRecord.builder()
                        .idempotencyKey(rs.getString("idempotency_key"))
                        .requestHash(rs.getString("request_hash"))
                        .responseJson(rs.getString("response_json"))
                        .status(rs.getString("status"))
                        .createdAt(rs.getTimestamp("created_at").toInstant())
                        .updatedAt(rs.getTimestamp("updated_at").toInstant())
                        .build());
            }
            return Optional.empty();
        }, idempotencyKey);
    }
    
    public boolean insert(String idempotencyKey, String requestHash) {
        String sql = """
            INSERT INTO idempotency_store (idempotency_key, request_hash, response_json, status, created_at, updated_at)
            VALUES (?, ?, '{}', 'PENDING', ?, ?)
            """;
        
        try {
            Instant now = Instant.now();
            int rows = jdbcTemplate.update(sql, 
                    idempotencyKey, 
                    requestHash, 
                    Timestamp.from(now),
                    Timestamp.from(now));
            return rows > 0;
        } catch (DuplicateKeyException e) {
            log.warn("Duplicate idempotency key: {}", idempotencyKey);
            return false;
        }
    }
    
    public void updateStatus(String idempotencyKey, String status, String responseJson) {
        String sql = """
            UPDATE idempotency_store
            SET status = ?, response_json = ?::jsonb, updated_at = ?
            WHERE idempotency_key = ?
            """;

        jdbcTemplate.update(sql, status, responseJson, Timestamp.from(Instant.now()), idempotencyKey);
    }

    public void delete(String idempotencyKey) {
        String sql = """
            DELETE FROM idempotency_store
            WHERE idempotency_key = ?
            """;

        int rows = jdbcTemplate.update(sql, idempotencyKey);
        log.debug("Deleted {} idempotency record(s) for key: {}", rows, idempotencyKey);
    }
}
