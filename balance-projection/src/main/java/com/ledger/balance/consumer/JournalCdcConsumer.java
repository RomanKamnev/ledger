package com.ledger.balance.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.balance.model.JournalCdcEvent;
import com.ledger.balance.service.BalanceProjectionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class JournalCdcConsumer {
    
    private final BalanceProjectionService balanceProjectionService;
    private final ObjectMapper objectMapper;
    
    /**
     * Consume CDC events from Debezium.
     * Topic format: {server.name}.{schema}.{table}
     * Example: ledger.public.ledger_journal
     */
    @KafkaListener(
            topics = "ledger.public.ledger_journal",
            groupId = "balance-projection-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        log.debug("Received CDC event from Kafka: partition={}, offset={}", partition, offset);
        
        try {
            // Parse Debezium envelope
            JsonNode root = objectMapper.readTree(message);
            
            // Check if this is a data change event (not a schema change)
            if (!root.has("payload")) {
                log.debug("Skipping non-data event");
                acknowledgment.acknowledge();
                return;
            }
            
            JsonNode payload = root.get("payload");
            
            // Extract operation type and after state
            String op = payload.has("op") ? payload.get("op").asText() : null;
            JsonNode after = payload.get("after");
            
            // We only care about inserts (c = create) in the journal
            if (!"c".equals(op) || after == null) {
                log.debug("Skipping non-insert operation: op={}", op);
                acknowledgment.acknowledge();
                return;
            }
            
            // Parse journal entry
            JournalCdcEvent event = parseJournalEntry(after);
            
            // Add Debezium metadata
            if (payload.has("source")) {
                JsonNode source = payload.get("source");
                event.setSourceTimestamp(source.has("ts_ms") ? source.get("ts_ms").asLong() : null);
                event.setTxId(source.has("txId") ? source.get("txId").asText() : null);
            }
            event.setOperation(op);
            
            log.info("Parsed CDC event: offset={}, account={}, type={}, amount={}",
                    event.getOffset(), event.getAccountId(), event.getEntryType(), event.getAmount());
            
            // Process event
            balanceProjectionService.processJournalEvent(event);
            
            // Acknowledge after successful processing
            acknowledgment.acknowledge();
            
            log.debug("Successfully processed CDC event at offset {}", offset);
            
        } catch (Exception e) {
            log.error("Error processing CDC event at offset {}: {}", offset, e.getMessage(), e);
            // Don't acknowledge - message will be retried
            throw new RuntimeException("Failed to process CDC event", e);
        }
    }
    
    private JournalCdcEvent parseJournalEntry(JsonNode after) {
        JournalCdcEvent event = new JournalCdcEvent();
        event.setOffset(after.get("offset").asLong());
        event.setTransactionId(after.get("transaction_id").asText());
        event.setIdempotencyKey(after.get("idempotency_key").asText());
        event.setAccountId(after.get("account_id").asText());
        event.setEntryType(after.get("entry_type").asText());
        event.setAmount(after.get("amount").asText());
        event.setCurrency(after.get("currency").asText());
        
        if (after.has("created_at")) {
            event.setCreatedAt(after.get("created_at").asLong());
        }
        
        return event;
    }
}
