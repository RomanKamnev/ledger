package com.ledger.journal.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.model.TransferCommand;
import com.ledger.journal.service.JournalWriterService;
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
public class TransferCommandConsumer {
    
    private final JournalWriterService journalWriterService;
    private final ObjectMapper objectMapper;
    
    @KafkaListener(
            topics = "payments.transfer.command",
            groupId = "ledger-service-group",
            containerFactory = "kafkaListenerContainerFactory")
    public void consume(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        log.info("Received transfer command from Kafka: partition={}, offset={}", partition, offset);
        
        try {
            TransferCommand command = objectMapper.readValue(message, TransferCommand.class);
            
            log.debug("Parsed command: {}", command);
            
            // Process command (with idempotency and retries)
            journalWriterService.processTransferCommand(command);
            
            // Manually commit offset after successful processing
            acknowledgment.acknowledge();
            
            log.info("Successfully processed transfer command: transactionId={}", 
                    command.getTransactionId());
            
        } catch (Exception e) {
            log.error("Error processing transfer command at offset {}: {}", offset, e.getMessage(), e);
            // Do not acknowledge - message will be retried
            throw new RuntimeException("Failed to process transfer command", e);
        }
    }
}
