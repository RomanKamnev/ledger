package com.ledger.journal.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.service.SagaCompensationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * Consumer for compensation requests.
 * Listens for events that require transaction reversal.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class CompensationRequestConsumer {
    
    private final SagaCompensationService sagaCompensationService;
    private final ObjectMapper objectMapper;
    
    @KafkaListener(
            topics = "ledger.compensation.request",
            groupId = "ledger-compensation-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        log.info("Received compensation request from Kafka: partition={}, offset={}", partition, offset);
        
        try {
            Map<String, Object> request = objectMapper.readValue(message, Map.class);
            
            String sagaId = (String) request.get("saga_id");
            String originalTxId = (String) request.get("transaction_id");
            String idempotencyKey = (String) request.get("idempotency_key");
            String fromAccount = (String) request.get("from_account");
            String toAccount = (String) request.get("to_account");
            String amount = request.get("amount").toString();
            String currency = (String) request.get("currency");
            String reason = (String) request.get("reason");
            
            log.info("Processing compensation request: sagaId={}, originalTx={}", sagaId, originalTxId);
            
            // Execute compensation
            sagaCompensationService.compensateTransfer(
                    sagaId,
                    originalTxId,
                    idempotencyKey,
                    fromAccount,
                    toAccount,
                    amount,
                    currency,
                    reason);
            
            acknowledgment.acknowledge();
            
            log.info("Successfully processed compensation request: sagaId={}", sagaId);
            
        } catch (Exception e) {
            log.error("Error processing compensation request at offset {}: {}", offset, e.getMessage(), e);
            throw new RuntimeException("Failed to process compensation request", e);
        }
    }
}
