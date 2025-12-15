package com.ledger.balance.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;

/**
 * Multi-Region CockroachDB Configuration
 *
 * Supports region-aware routing to nearest CRDB node for low-latency reads.
 * Uses follower reads when consistency is not critical.
 */
@Configuration
@Profile("crdb-multi-region")
@Slf4j
public class CrdbMultiRegionConfig {

    @Value("${app.region:us-east1}")
    private String currentRegion;

    @Value("${crdb.datasource.username:root}")
    private String crdbUsername;

    @Value("${crdb.datasource.password:}")
    private String crdbPassword;

    @Value("${crdb.datasource.pool-size:20}")
    private int poolSize;

    // Regional CRDB endpoints
    private static final Map<String, String> REGIONAL_ENDPOINTS = Map.of(
        "us-east1", "cockroachdb-us-east1:26257",
        "us-west1", "cockroachdb-us-west1:26257",
        "eu-west1", "cockroachdb-eu-west1:26257"
    );

    /**
     * Primary DataSource - connects to nearest CRDB region
     */
    @Bean(name = "crdbDataSource")
    @Primary
    public DataSource crdbDataSource() {
        String endpoint = REGIONAL_ENDPOINTS.getOrDefault(currentRegion, "cockroachdb-public:26257");

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(buildJdbcUrl(endpoint, currentRegion, false));
        config.setUsername(crdbUsername);
        config.setPassword(crdbPassword);
        config.setDriverClassName("org.postgresql.Driver");

        // Connection pool settings
        config.setMaximumPoolSize(poolSize);
        config.setMinimumIdle(5);
        config.setConnectionTimeout(3000); // 3s
        config.setIdleTimeout(600000); // 10min
        config.setMaxLifetime(1800000); // 30min

        // Read-only for query service
        config.setReadOnly(true);
        config.setAutoCommit(true);

        // Connection test
        config.setConnectionTestQuery("SELECT 1");

        // Pool name for monitoring
        config.setPoolName("crdb-" + currentRegion);

        log.info("Configuring primary CRDB DataSource: region={}, endpoint={}", currentRegion, endpoint);
        return new HikariDataSource(config);
    }

    /**
     * Follower Reads DataSource - for eventually consistent queries with lowest latency
     * Uses AS OF SYSTEM TIME for reading from local follower replicas
     */
    @Bean(name = "crdbFollowerDataSource")
    public DataSource crdbFollowerDataSource() {
        String endpoint = REGIONAL_ENDPOINTS.getOrDefault(currentRegion, "cockroachdb-public:26257");

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(buildJdbcUrl(endpoint, currentRegion, true));
        config.setUsername(crdbUsername);
        config.setPassword(crdbPassword);
        config.setDriverClassName("org.postgresql.Driver");

        // Larger pool for follower reads (higher throughput)
        config.setMaximumPoolSize(poolSize * 2);
        config.setMinimumIdle(10);
        config.setConnectionTimeout(2000); // 2s - faster timeout for followers
        config.setIdleTimeout(600000);
        config.setMaxLifetime(1800000);

        config.setReadOnly(true);
        config.setAutoCommit(true);
        config.setConnectionTestQuery("SELECT 1");
        config.setPoolName("crdb-follower-" + currentRegion);

        log.info("Configuring follower reads CRDB DataSource: region={}, endpoint={}", currentRegion, endpoint);
        return new HikariDataSource(config);
    }

    @Bean(name = "crdbJdbcTemplate")
    @Primary
    public JdbcTemplate crdbJdbcTemplate(DataSource crdbDataSource) {
        JdbcTemplate template = new JdbcTemplate(crdbDataSource);
        template.setQueryTimeout(5); // 5 seconds
        return template;
    }

    @Bean(name = "crdbFollowerJdbcTemplate")
    public JdbcTemplate crdbFollowerJdbcTemplate(DataSource crdbFollowerDataSource) {
        JdbcTemplate template = new JdbcTemplate(crdbFollowerDataSource);
        template.setQueryTimeout(3); // 3 seconds - faster for follower reads
        return template;
    }

    /**
     * Build JDBC URL with region-specific options
     */
    private String buildJdbcUrl(String endpoint, String region, boolean followerReads) {
        StringBuilder url = new StringBuilder();
        url.append("jdbc:postgresql://").append(endpoint).append("/ledger_read");
        url.append("?sslmode=disable");
        url.append("&ApplicationName=balance-projection-").append(region);

        // Set locality preference for query routing
        url.append("&options=-c locality=region:").append(region);

        // Enable follower reads for eventually consistent queries
        if (followerReads) {
            url.append(" -c default_transaction_use_follower_reads=on");
            url.append(" -c experimental_follower_read_timestamp=-5s"); // 5s staleness acceptable
        }

        return url.toString();
    }

    /**
     * Get region from pod metadata or environment
     */
    public String getCurrentRegion() {
        return currentRegion;
    }

    /**
     * Check if endpoint is available for a region
     */
    public boolean isRegionAvailable(String region) {
        return REGIONAL_ENDPOINTS.containsKey(region);
    }
}
