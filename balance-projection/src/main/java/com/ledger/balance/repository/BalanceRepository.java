package com.ledger.balance.repository;

import com.ledger.balance.model.AccountBalance;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;

@Repository
@RequiredArgsConstructor
@Slf4j
public class BalanceRepository {
    
    private final JdbcTemplate jdbcTemplate;
    
    public Optional<AccountBalance> findByAccountId(String accountId) {
        String sql = """
            SELECT account_id, balance, currency, last_offset, updated_at, version
            FROM account_balances
            WHERE account_id = ?
            """;
        
        try {
            return jdbcTemplate.query(sql, rs -> {
                if (rs.next()) {
                    return Optional.of(AccountBalance.builder()
                            .accountId(rs.getString("account_id"))
                            .balance(rs.getBigDecimal("balance"))
                            .currency(rs.getString("currency"))
                            .lastOffset(rs.getLong("last_offset"))
                            .updatedAt(rs.getTimestamp("updated_at").toInstant())
                            .version(rs.getLong("version"))
                            .build());
                }
                return Optional.empty();
            }, accountId);
        } catch (EmptyResultDataAccessException e) {
            return Optional.empty();
        }
    }
    
    /**
     * Update balance with optimistic locking.
     * Returns true if update was successful, false if version conflict.
     */
    public boolean updateBalance(
            String accountId, 
            BigDecimal balanceDelta, 
            String currency,
            Long newOffset,
            Long expectedVersion) {
        
        String sql = """
            UPDATE account_balances
            SET balance = balance + ?,
                last_offset = ?,
                updated_at = ?,
                version = version + 1
            WHERE account_id = ?
                AND version = ?
                AND last_offset < ?
            """;
        
        Instant now = Instant.now();
        int rows = jdbcTemplate.update(sql,
                balanceDelta,
                newOffset,
                Timestamp.from(now),
                accountId,
                expectedVersion,
                newOffset);
        
        if (rows > 0) {
            log.debug("Updated balance for account {}: delta={}, newOffset={}", 
                    accountId, balanceDelta, newOffset);
            return true;
        } else {
            log.warn("Failed to update balance (version conflict or old offset): account={}, offset={}", 
                    accountId, newOffset);
            return false;
        }
    }
    
    /**
     * Insert new account balance.
     *
     * Returns true if insert succeeded. False indicates another thread inserted first;
     * caller should re-read and apply the event via update path.
     */
    public boolean insertBalance(String accountId, BigDecimal balance, String currency, Long offset) {
        String sql = """
            INSERT INTO account_balances (account_id, balance, currency, last_offset, updated_at, version)
            VALUES (?, ?, ?, ?, ?, 0)
            ON CONFLICT (account_id) DO NOTHING
            """;

        Instant now = Instant.now();
        int rows = jdbcTemplate.update(sql, accountId, balance, currency, offset, Timestamp.from(now));

        if (rows > 0) {
            log.info("Inserted balance for account {}: balance={}, currency={}, offset={}",
                    accountId, balance, currency, offset);
        } else {
            log.debug("Insert skipped for account {} (row already exists)", accountId);
        }

        return rows > 0;
    }
    
    /**
     * Recalculate balance from journal for replay scenarios.
     */
    public BigDecimal recalculateBalance(String accountId) {
        String sql = """
            SELECT 
                COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END), 0) -
                COALESCE(SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END), 0) as balance
            FROM ledger_journal
            WHERE account_id = ?
            """;
        
        BigDecimal balance = jdbcTemplate.queryForObject(sql, BigDecimal.class, accountId);
        log.info("Recalculated balance for account {}: {}", accountId, balance);
        return balance != null ? balance : BigDecimal.ZERO;
    }
}
