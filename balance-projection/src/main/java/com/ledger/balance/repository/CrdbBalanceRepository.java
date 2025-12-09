package com.ledger.balance.repository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Repository for reading account balances from CockroachDB.
 *
 * Data is populated by Flink CDC pipeline from PostgreSQL ledger.
 * Supports read-after-write consistency via version tracking.
 */
@Repository
@RequiredArgsConstructor
@Slf4j
public class CrdbBalanceRepository {

    @Qualifier("crdbJdbcTemplate")
    private final JdbcTemplate crdbJdbcTemplate;

    /**
     * Read account balance from CRDB projection
     */
    public Optional<AccountBalanceProjection> findByAccountId(UUID accountId) {
        String sql = """
            SELECT
                account_id,
                available_balance,
                pending_balance,
                reserved_balance,
                last_entry_id,
                last_updated_at,
                version
            FROM account_balances
            WHERE account_id = ?
            """;

        try {
            return crdbJdbcTemplate.query(sql, rs -> {
                if (rs.next()) {
                    return Optional.of(AccountBalanceProjection.builder()
                        .accountId((UUID) rs.getObject("account_id"))
                        .availableBalance(rs.getBigDecimal("available_balance"))
                        .pendingBalance(rs.getBigDecimal("pending_balance"))
                        .reservedBalance(rs.getBigDecimal("reserved_balance"))
                        .lastEntryId(rs.getLong("last_entry_id"))
                        .lastUpdatedAt(rs.getTimestamp("last_updated_at").toInstant())
                        .version(rs.getLong("version"))
                        .build());
                }
                return Optional.empty();
            }, accountId);
        } catch (EmptyResultDataAccessException e) {
            log.debug("Balance not found for account {}", accountId);
            return Optional.empty();
        }
    }

    /**
     * Read balance with minimum version requirement (for read-after-write consistency)
     *
     * @param accountId Account to query
     * @param minVersion Minimum version required (from X-Ledger-Version header)
     * @return Balance if version >= minVersion, empty if not yet updated
     */
    public Optional<AccountBalanceProjection> findByAccountIdWithVersion(UUID accountId, Long minVersion) {
        String sql = """
            SELECT
                account_id,
                available_balance,
                pending_balance,
                reserved_balance,
                last_entry_id,
                last_updated_at,
                version
            FROM account_balances
            WHERE account_id = ?
              AND version >= ?
            """;

        try {
            return crdbJdbcTemplate.query(sql, rs -> {
                if (rs.next()) {
                    return Optional.of(AccountBalanceProjection.builder()
                        .accountId((UUID) rs.getObject("account_id"))
                        .availableBalance(rs.getBigDecimal("available_balance"))
                        .pendingBalance(rs.getBigDecimal("pending_balance"))
                        .reservedBalance(rs.getBigDecimal("reserved_balance"))
                        .lastEntryId(rs.getLong("last_entry_id"))
                        .lastUpdatedAt(rs.getTimestamp("last_updated_at").toInstant())
                        .version(rs.getLong("version"))
                        .build());
                }
                return Optional.empty();
            }, accountId, minVersion);
        } catch (EmptyResultDataAccessException e) {
            log.debug("Balance not found or version too old for account {}, minVersion={}", accountId, minVersion);
            return Optional.empty();
        }
    }

    /**
     * DTO for CRDB account balance projection
     */
    @lombok.Data
    @lombok.Builder
    public static class AccountBalanceProjection {
        private UUID accountId;
        private BigDecimal availableBalance;
        private BigDecimal pendingBalance;
        private BigDecimal reservedBalance;
        private Long lastEntryId;
        private Instant lastUpdatedAt;
        private Long version;

        /**
         * Total balance (available + pending + reserved)
         */
        public BigDecimal getTotalBalance() {
            return availableBalance
                .add(pendingBalance != null ? pendingBalance : BigDecimal.ZERO)
                .add(reservedBalance != null ? reservedBalance : BigDecimal.ZERO);
        }
    }
}
