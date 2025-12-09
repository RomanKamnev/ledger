package com.ledger.flink.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ledger.flink.model.LedgerEntry;
import org.apache.flink.api.common.functions.MapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Deserializes Debezium CDC JSON messages to LedgerEntry objects
 */
public class LedgerEntryDeserializer implements MapFunction<String, LedgerEntry> {

    private static final Logger LOG = LoggerFactory.getLogger(LedgerEntryDeserializer.class);
    private static final ObjectMapper MAPPER = new ObjectMapper()
        .registerModule(new JavaTimeModule());

    @Override
    public LedgerEntry map(String json) throws Exception {
        try {
            JsonNode root = MAPPER.readTree(json);

            // Get operation type
            String op = root.path("op").asText();

            // Only process inserts and updates (not deletes)
            if (!"c".equals(op) && !"r".equals(op) && !"u".equals(op)) {
                LOG.debug("Skipping operation: {}", op);
                return null;
            }

            // Get the after state (for insert/update)
            JsonNode after = root.path("after");
            if (after.isMissingNode()) {
                LOG.warn("Missing 'after' field in CDC event");
                return null;
            }

            // Parse ledger entry fields
            return LedgerEntry.builder()
                .entryId(after.path("entry_id").asLong())
                .idempotencyKey(parseUUID(after.path("idempotency_key").asText()))
                .accountId(parseUUID(after.path("account_id").asText()))
                .amount(new BigDecimal(after.path("amount").asText()))
                .entryType(after.path("entry_type").asText())
                .status(after.path("status").asText("COMPLETED"))
                .transactionId(parseUUID(after.path("transaction_id").asText()))
                .description(after.path("description").asText(null))
                .createdAt(parseTimestamp(after.path("created_at").asText()))
                .updatedAt(parseTimestamp(after.path("updated_at").asText()))
                .build();

        } catch (Exception e) {
            LOG.error("Failed to deserialize CDC event: {}", json, e);
            return null;
        }
    }

    private UUID parseUUID(String value) {
        if (value == null || value.isEmpty() || "null".equals(value)) {
            return null;
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            LOG.warn("Invalid UUID: {}", value);
            return null;
        }
    }

    private Instant parseTimestamp(String value) {
        if (value == null || value.isEmpty() || "null".equals(value)) {
            return Instant.now();
        }
        try {
            // Handle microseconds from PostgreSQL
            if (value.contains(".")) {
                return Instant.parse(value);
            } else {
                return Instant.parse(value + "Z");
            }
        } catch (Exception e) {
            LOG.warn("Invalid timestamp: {}", value);
            return Instant.now();
        }
    }
}
