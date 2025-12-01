package com.ledger.payments.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransferCommand {
    
    @JsonProperty("command_id")
    private String commandId;
    
    @JsonProperty("idempotency_key")
    private String idempotencyKey;
    
    @JsonProperty("transaction_id")
    private String transactionId;
    
    @JsonProperty("from_account")
    private String fromAccount;
    
    @JsonProperty("to_account")
    private String toAccount;
    
    private BigDecimal amount;
    
    private String currency;
    
    private String description;
    
    @JsonProperty("requested_at")
    private Instant requestedAt;
    
    @JsonProperty("request_hash")
    private String requestHash;
}
