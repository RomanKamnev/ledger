package com.ledger.balance.controller;

import com.ledger.balance.config.ShardedCrdbConfig.ShardResolver;
import com.ledger.balance.config.ShardedCrdbConfig.ShardRouter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Balance Query Controller with Application-Level Sharding
 *
 * Routes queries to appropriate CRDB shard based on account ID.
 */
@RestController
@Profile("sharded-crdb")
@RequestMapping("/api/v1/balance/sharded")
@RequiredArgsConstructor
@Slf4j
public class ShardedBalanceController {

    private final ShardRouter shardRouter;
    private final ShardResolver shardResolver;

    /**
     * Get balance from appropriate shard
     */
    @GetMapping("/{accountId}")
    public ResponseEntity<BalanceResponse> getBalance(@PathVariable UUID accountId) {
        log.debug("Query balance for account: {}", accountId);

        // Determine shard
        String shard = shardResolver.resolveShardByAccountId(accountId);
        log.debug("Routing to shard: {}", shard);

        // Execute query on shard
        BalanceResponse balance = shardRouter.executeOnShard(accountId, ds -> {
            JdbcTemplate jdbc = new JdbcTemplate(ds);
            return queryBalance(jdbc, accountId);
        });

        if (balance == null) {
            return ResponseEntity.notFound().build();
        }

        // Add shard info to response headers
        return ResponseEntity.ok()
            .header("X-Shard", shard)
            .body(balance);
    }

    /**
     * Get balances for multiple accounts (potentially cross-shard)
     */
    @PostMapping("/batch")
    public ResponseEntity<List<BalanceResponse>> getBatchBalances(
        @RequestBody BatchRequest request
    ) {
        log.debug("Batch query for {} accounts", request.getAccountIds().size());

        // Group accounts by shard
        Map<String, List<UUID>> accountsByShard = request.getAccountIds().stream()
            .collect(Collectors.groupingBy(shardResolver::resolveShardByAccountId));

        log.debug("Accounts distributed across {} shards", accountsByShard.size());

        // Query each shard in parallel
        List<BalanceResponse> results = accountsByShard.entrySet().parallelStream()
            .flatMap(entry -> {
                String shard = entry.getKey();
                List<UUID> accountIds = entry.getValue();

                DataSource ds = shardRouter.getDataSource(shard);
                JdbcTemplate jdbc = new JdbcTemplate(ds);

                return queryBalances(jdbc, accountIds).stream();
            })
            .collect(Collectors.toList());

        return ResponseEntity.ok(results);
    }

    /**
     * Get statistics from all shards (federation)
     */
    @GetMapping("/stats/global")
    public ResponseEntity<GlobalStatsResponse> getGlobalStats() {
        log.debug("Query global statistics across all shards");

        // Execute on all shards
        Map<String, ShardStats> statsByShard = shardRouter.executeOnAllShards(ds -> {
            JdbcTemplate jdbc = new JdbcTemplate(ds);
            return queryShardStats(jdbc);
        });

        // Aggregate results
        long totalAccounts = statsByShard.values().stream()
            .mapToLong(ShardStats::getAccountCount)
            .sum();

        BigDecimal totalBalance = statsByShard.values().stream()
            .map(ShardStats::getTotalBalance)
            .reduce(BigDecimal.ZERO, BigDecimal::add);

        GlobalStatsResponse response = GlobalStatsResponse.builder()
            .totalAccounts(totalAccounts)
            .totalBalance(totalBalance)
            .shardStats(statsByShard)
            .build();

        return ResponseEntity.ok(response);
    }

    /**
     * Health check per shard
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, ShardHealth>> getShardHealth() {
        Map<String, ShardHealth> health = new HashMap<>();

        for (String shard : shardResolver.getAllShards()) {
            try {
                DataSource ds = shardRouter.getDataSource(shard);
                JdbcTemplate jdbc = new JdbcTemplate(ds);

                // Simple health check
                Integer result = jdbc.queryForObject("SELECT 1", Integer.class);

                health.put(shard, ShardHealth.builder()
                    .status("UP")
                    .responseTime(checkResponseTime(ds))
                    .build());

            } catch (Exception e) {
                log.error("Shard {} health check failed", shard, e);
                health.put(shard, ShardHealth.builder()
                    .status("DOWN")
                    .error(e.getMessage())
                    .build());
            }
        }

        return ResponseEntity.ok(health);
    }

    // Helper methods

    private BalanceResponse queryBalance(JdbcTemplate jdbc, UUID accountId) {
        String sql = """
            SELECT account_id, available_balance, pending_balance, reserved_balance,
                   last_entry_id, last_updated_at, version
            FROM account_balances
            WHERE account_id = ?
            """;

        try {
            return jdbc.query(sql, rs -> {
                if (rs.next()) {
                    return BalanceResponse.builder()
                        .accountId((UUID) rs.getObject("account_id"))
                        .availableBalance(rs.getBigDecimal("available_balance"))
                        .pendingBalance(rs.getBigDecimal("pending_balance"))
                        .reservedBalance(rs.getBigDecimal("reserved_balance"))
                        .lastEntryId(rs.getLong("last_entry_id"))
                        .lastUpdatedAt(rs.getTimestamp("last_updated_at").toInstant())
                        .version(rs.getLong("version"))
                        .build();
                }
                return null;
            }, accountId);
        } catch (Exception e) {
            log.error("Failed to query balance for account {}", accountId, e);
            return null;
        }
    }

    private List<BalanceResponse> queryBalances(JdbcTemplate jdbc, List<UUID> accountIds) {
        if (accountIds.isEmpty()) {
            return Collections.emptyList();
        }

        String placeholders = String.join(",", Collections.nCopies(accountIds.size(), "?"));
        String sql = String.format("""
            SELECT account_id, available_balance, pending_balance, reserved_balance,
                   last_entry_id, last_updated_at, version
            FROM account_balances
            WHERE account_id IN (%s)
            """, placeholders);

        return jdbc.query(sql, rs -> {
            List<BalanceResponse> results = new ArrayList<>();
            while (rs.next()) {
                results.add(BalanceResponse.builder()
                    .accountId((UUID) rs.getObject("account_id"))
                    .availableBalance(rs.getBigDecimal("available_balance"))
                    .pendingBalance(rs.getBigDecimal("pending_balance"))
                    .reservedBalance(rs.getBigDecimal("reserved_balance"))
                    .lastEntryId(rs.getLong("last_entry_id"))
                    .lastUpdatedAt(rs.getTimestamp("last_updated_at").toInstant())
                    .version(rs.getLong("version"))
                    .build());
            }
            return results;
        }, accountIds.toArray());
    }

    private ShardStats queryShardStats(JdbcTemplate jdbc) {
        String sql = """
            SELECT
                COUNT(*) as account_count,
                COALESCE(SUM(available_balance), 0) as total_balance,
                COALESCE(MAX(last_updated_at), NOW()) as last_update
            FROM account_balances
            """;

        return jdbc.query(sql, rs -> {
            if (rs.next()) {
                return ShardStats.builder()
                    .accountCount(rs.getLong("account_count"))
                    .totalBalance(rs.getBigDecimal("total_balance"))
                    .lastUpdate(rs.getTimestamp("last_update").toInstant())
                    .build();
            }
            return ShardStats.builder().build();
        });
    }

    private long checkResponseTime(DataSource ds) {
        long start = System.currentTimeMillis();
        try {
            JdbcTemplate jdbc = new JdbcTemplate(ds);
            jdbc.queryForObject("SELECT 1", Integer.class);
        } catch (Exception e) {
            return -1;
        }
        return System.currentTimeMillis() - start;
    }

    // DTOs

    @lombok.Data
    @lombok.Builder
    public static class BalanceResponse {
        private UUID accountId;
        private BigDecimal availableBalance;
        private BigDecimal pendingBalance;
        private BigDecimal reservedBalance;
        private Long lastEntryId;
        private Instant lastUpdatedAt;
        private Long version;
    }

    @lombok.Data
    public static class BatchRequest {
        private List<UUID> accountIds;
    }

    @lombok.Data
    @lombok.Builder
    public static class GlobalStatsResponse {
        private long totalAccounts;
        private BigDecimal totalBalance;
        private Map<String, ShardStats> shardStats;
    }

    @lombok.Data
    @lombok.Builder
    public static class ShardStats {
        private long accountCount;
        private BigDecimal totalBalance;
        private Instant lastUpdate;
    }

    @lombok.Data
    @lombok.Builder
    public static class ShardHealth {
        private String status;
        private Long responseTime;
        private String error;
    }
}
