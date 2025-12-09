package com.ledger.balance.config;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * CockroachDB DataSource configuration for read-side queries.
 *
 * This replaces PostgreSQL for balance queries, reading from
 * Flink-projected data in CRDB.
 */
@Configuration
@Slf4j
public class CrdbDataSourceConfig {

    @Value("${crdb.datasource.url:jdbc:postgresql://cockroachdb-public:26257/ledger_read?sslmode=disable}")
    private String crdbJdbcUrl;

    @Value("${crdb.datasource.username:root}")
    private String crdbUsername;

    @Value("${crdb.datasource.password:}")
    private String crdbPassword;

    @Value("${crdb.datasource.pool-size:20}")
    private int poolSize;

    @Bean(name = "crdbDataSource")
    @Primary
    public DataSource crdbDataSource() {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(crdbJdbcUrl);
        config.setUsername(crdbUsername);
        config.setPassword(crdbPassword);
        config.setDriverClassName("org.postgresql.Driver");

        // Connection pool settings optimized for read-heavy workload
        config.setMaximumPoolSize(poolSize);
        config.setMinimumIdle(5);
        config.setConnectionTimeout(3000); // 3s
        config.setIdleTimeout(600000); // 10min
        config.setMaxLifetime(1800000); // 30min

        // Performance settings
        config.setAutoCommit(true);
        config.setReadOnly(true); // Read-only queries

        // Connection test
        config.setConnectionTestQuery("SELECT 1");

        log.info("Configuring CockroachDB DataSource: {}", crdbJdbcUrl);
        return new HikariDataSource(config);
    }

    @Bean(name = "crdbJdbcTemplate")
    @Primary
    public JdbcTemplate crdbJdbcTemplate(DataSource crdbDataSource) {
        JdbcTemplate template = new JdbcTemplate(crdbDataSource);
        template.setQueryTimeout(5); // 5 seconds query timeout
        return template;
    }
}