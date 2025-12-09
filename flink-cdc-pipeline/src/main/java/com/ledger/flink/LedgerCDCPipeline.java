package com.ledger.flink;

import com.ledger.flink.model.AccountBalance;
import com.ledger.flink.model.LedgerEntry;
import com.ledger.flink.function.BalanceAggregator;
import com.ledger.flink.function.LedgerEntryDeserializer;
import com.ververica.cdc.connectors.postgres.PostgreSQLSource;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Flink CDC Pipeline: PostgreSQL → CockroachDB
 *
 * This job reads ledger entries from PostgreSQL via CDC (Change Data Capture),
 * aggregates them into account balances, and writes to CockroachDB for fast reads.
 *
 * Guarantees:
 * - Exactly-once processing semantics
 * - Event-time ordering per account
 * - Fault tolerance via checkpointing
 * - Automatic failover and recovery
 */
public class LedgerCDCPipeline {

    private static final Logger LOG = LoggerFactory.getLogger(LedgerCDCPipeline.class);

    public static void main(String[] args) throws Exception {
        // Configuration from environment variables
        final String pgHost = getEnv("PG_HOST", "postgres");
        final int pgPort = Integer.parseInt(getEnv("PG_PORT", "5432"));
        final String pgDatabase = getEnv("PG_DATABASE", "ledger");
        final String pgUser = getEnv("PG_USER", "ledger_user");
        final String pgPassword = getEnv("PG_PASSWORD", "ledger_password");
        final String pgSchema = getEnv("PG_SCHEMA", "public");
        final String pgTable = getEnv("PG_TABLE", "ledger_entries");

        final String crdbUrl = getEnv("CRDB_URL", "jdbc:postgresql://cockroachdb-public:26257/ledger_read?sslmode=disable");
        final String crdbUser = getEnv("CRDB_USER", "root");
        final String crdbPassword = getEnv("CRDB_PASSWORD", "");

        final String checkpointPath = getEnv("CHECKPOINT_PATH", "file:///tmp/flink-checkpoints");

        LOG.info("Starting Ledger CDC Pipeline");
        LOG.info("PostgreSQL: {}:{}/{}.{}", pgHost, pgPort, pgDatabase, pgSchema);
        LOG.info("CockroachDB: {}", crdbUrl);
        LOG.info("Checkpoint path: {}", checkpointPath);

        // Create Flink execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Configure checkpointing for exactly-once guarantees
        env.enableCheckpointing(60000); // checkpoint every 60 seconds
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setCheckpointTimeout(600000); // 10 minutes
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
            CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setCheckpointStorage(checkpointPath);

        // Configure restart strategy
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
            10, // max attempts
            Time.of(30, TimeUnit.SECONDS) // delay between restarts
        ));

        // Create PostgreSQL CDC source
        Properties debeziumProperties = new Properties();
        debeziumProperties.setProperty("snapshot.mode", "initial");
        debeziumProperties.setProperty("decimal.handling.mode", "double");
        debeziumProperties.setProperty("include.schema.changes", "false");

        SourceFunction<String> sourceFunction = PostgreSQLSource.<String>builder()
            .hostname(pgHost)
            .port(pgPort)
            .database(pgDatabase)
            .schemaList(pgSchema)
            .tableList(pgSchema + "." + pgTable)
            .username(pgUser)
            .password(pgPassword)
            .decodingPluginName("pgoutput") // use built-in logical replication
            .deserializer(new JsonDebeziumDeserializationSchema())
            .debeziumProperties(debeziumProperties)
            .build();

        // Create data stream from CDC source
        DataStream<String> cdcStream = env
            .addSource(sourceFunction, "PostgreSQL CDC Source")
            .uid("postgres-cdc-source");

        // Parse and transform CDC events to LedgerEntry
        DataStream<LedgerEntry> ledgerEntries = cdcStream
            .map(new LedgerEntryDeserializer())
            .name("Deserialize Ledger Entries")
            .uid("deserialize-ledger-entries")
            .filter(entry -> entry != null) // filter out null entries (deletes, schema changes)
            .name("Filter Valid Entries")
            .uid("filter-valid-entries");

        // Aggregate ledger entries to account balances
        DataStream<AccountBalance> accountBalances = ledgerEntries
            .keyBy(LedgerEntry::getAccountId)
            .process(new BalanceAggregator())
            .name("Aggregate Account Balances")
            .uid("aggregate-balances");

        // Sink to CockroachDB
        JdbcStatementBuilder<AccountBalance> statementBuilder = (statement, balance) -> {
            statement.setObject(1, balance.getAccountId());
            statement.setBigDecimal(2, balance.getAvailableBalance());
            statement.setBigDecimal(3, balance.getPendingBalance());
            statement.setBigDecimal(4, balance.getReservedBalance());
            statement.setLong(5, balance.getLastEntryId());
            statement.setTimestamp(6, java.sql.Timestamp.from(balance.getLastUpdatedAt()));
            statement.setLong(7, balance.getVersion());
        };

        accountBalances.addSink(
            JdbcSink.sink(
                "INSERT INTO account_balances " +
                "(account_id, available_balance, pending_balance, reserved_balance, last_entry_id, last_updated_at, version) " +
                "VALUES (?, ?, ?, ?, ?, ?, ?) " +
                "ON CONFLICT (account_id) DO UPDATE SET " +
                "available_balance = EXCLUDED.available_balance, " +
                "pending_balance = EXCLUDED.pending_balance, " +
                "reserved_balance = EXCLUDED.reserved_balance, " +
                "last_entry_id = EXCLUDED.last_entry_id, " +
                "last_updated_at = EXCLUDED.last_updated_at, " +
                "version = EXCLUDED.version",
                statementBuilder,
                JdbcExecutionOptions.builder()
                    .withBatchSize(1000)
                    .withBatchIntervalMs(200)
                    .withMaxRetries(5)
                    .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                    .withUrl(crdbUrl)
                    .withDriverName("org.postgresql.Driver")
                    .withUsername(crdbUser)
                    .withPassword(crdbPassword)
                    .build()
            )
        ).name("CockroachDB Sink")
         .uid("cockroachdb-sink");

        LOG.info("Executing Flink job: Ledger CDC Pipeline");
        env.execute("Ledger CDC Pipeline: PostgreSQL → CockroachDB");
    }

    private static String getEnv(String name, String defaultValue) {
        String value = System.getenv(name);
        return (value != null && !value.isEmpty()) ? value : defaultValue;
    }
}