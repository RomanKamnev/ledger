package com.ledger.balance.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Application-Level Sharding with Free CockroachDB
 *
 * Deploys 3 independent CRDB clusters (one per region).
 * Application routes queries based on account region/shard.
 *
 * Benefits:
 * - FREE (no Enterprise license)
 * - Data residency compliance (GDPR)
 * - Independent failures (blast radius limited)
 * - Linear scalability
 *
 * Trade-offs:
 * - No automatic cross-region failover
 * - Cross-region queries require federation
 * - Application complexity
 */
@Configuration
@Profile("sharded-crdb")
@Slf4j
public class ShardedCrdbConfig {

    private static final String USERNAME = "root";
    private static final String PASSWORD = "";

    /**
     * Shard endpoints (independent CRDB clusters)
     */
    private static final Map<String, String> SHARD_ENDPOINTS = Map.of(
        "us-east1", "cockroachdb-public-us-east1:26257",
        "us-west1", "cockroachdb-public-us-west1:26257",
        "eu-west1", "cockroachdb-public-eu-west1:26257"
    );

    /**
     * DataSource per shard
     */
    @Bean
    public Map<String, DataSource> shardDataSources() {
        Map<String, DataSource> dataSources = new HashMap<>();

        for (Map.Entry<String, String> entry : SHARD_ENDPOINTS.entrySet()) {
            String shard = entry.getKey();
            String endpoint = entry.getValue();

            DataSource ds = createDataSource(shard, endpoint);
            dataSources.put(shard, ds);

            log.info("Configured CRDB shard: {} -> {}", shard, endpoint);
        }

        return dataSources;
    }

    /**
     * Shard Resolver - determines which shard to use for an account
     */
    @Bean
    public ShardResolver shardResolver() {
        return new ShardResolver();
    }

    /**
     * Shard Router - routes queries to correct DataSource
     */
    @Bean
    public ShardRouter shardRouter(Map<String, DataSource> shardDataSources,
                                    ShardResolver shardResolver) {
        return new ShardRouter(shardDataSources, shardResolver);
    }

    private DataSource createDataSource(String shard, String endpoint) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://" + endpoint + "/ledger_read?sslmode=disable");
        config.setUsername(USERNAME);
        config.setPassword(PASSWORD);
        config.setDriverClassName("org.postgresql.Driver");

        // Pool settings
        config.setMaximumPoolSize(10);
        config.setMinimumIdle(2);
        config.setConnectionTimeout(3000);
        config.setIdleTimeout(600000);
        config.setMaxLifetime(1800000);

        config.setReadOnly(true);
        config.setAutoCommit(true);
        config.setConnectionTestQuery("SELECT 1");
        config.setPoolName("crdb-shard-" + shard);

        return new HikariDataSource(config);
    }

    /**
     * Shard Resolver - determines shard based on account ID
     */
    public static class ShardResolver {

        /**
         * Resolve shard based on account ID prefix
         *
         * Strategy: First character of UUID determines shard
         * - 0-4 -> us-east1
         * - 5-9 -> us-west1
         * - a-f -> eu-west1
         */
        public String resolveShardByAccountId(UUID accountId) {
            String uuidString = accountId.toString();
            char firstChar = uuidString.charAt(0);

            if (firstChar >= '0' && firstChar <= '4') {
                return "us-east1";
            } else if (firstChar >= '5' && firstChar <= '9') {
                return "us-west1";
            } else {
                return "eu-west1";
            }
        }

        /**
         * Resolve shard based on account metadata (for compliance)
         *
         * Example: Account has "country" field
         * - US -> us-east1 or us-west1
         * - EU -> eu-west1
         */
        public String resolveShardByCountry(String country) {
            if (country == null) {
                return "us-east1"; // default
            }

            // EU countries
            if (country.matches("DE|FR|IT|ES|GB|NL|PL|BE|AT|SE|CZ|PT|GR|HU|RO|DK|FI|IE|HR|SK|BG|LT|SI|LV|EE|CY|LU|MT")) {
                return "eu-west1";
            }

            // US West Coast states
            if (country.equals("US") && isWestCoast()) {
                return "us-west1";
            }

            // Default to US East
            return "us-east1";
        }

        private boolean isWestCoast() {
            // Can be enhanced with state/zip code logic
            return false;
        }

        /**
         * Get all shards (for federation queries)
         */
        public String[] getAllShards() {
            return new String[]{"us-east1", "us-west1", "eu-west1"};
        }
    }

    /**
     * Shard Router - routes queries to correct shard
     */
    public static class ShardRouter {

        private final Map<String, DataSource> shardDataSources;
        private final ShardResolver shardResolver;

        public ShardRouter(Map<String, DataSource> shardDataSources,
                          ShardResolver shardResolver) {
            this.shardDataSources = shardDataSources;
            this.shardResolver = shardResolver;
        }

        /**
         * Get DataSource for specific account
         */
        public DataSource getDataSource(UUID accountId) {
            String shard = shardResolver.resolveShardByAccountId(accountId);
            return shardDataSources.get(shard);
        }

        /**
         * Get DataSource for specific shard
         */
        public DataSource getDataSource(String shard) {
            return shardDataSources.get(shard);
        }

        /**
         * Get all DataSources (for cross-shard queries)
         */
        public Map<String, DataSource> getAllDataSources() {
            return shardDataSources;
        }

        /**
         * Execute query on specific shard
         */
        public <T> T executeOnShard(UUID accountId, ShardQuery<T> query) {
            DataSource ds = getDataSource(accountId);
            return query.execute(ds);
        }

        /**
         * Execute query on all shards (federation)
         */
        public <T> Map<String, T> executeOnAllShards(ShardQuery<T> query) {
            Map<String, T> results = new HashMap<>();

            for (Map.Entry<String, DataSource> entry : shardDataSources.entrySet()) {
                String shard = entry.getKey();
                DataSource ds = entry.getValue();

                T result = query.execute(ds);
                results.put(shard, result);
            }

            return results;
        }
    }

    @FunctionalInterface
    public interface ShardQuery<T> {
        T execute(DataSource dataSource);
    }
}
