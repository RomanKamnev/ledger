package com.ledger.payments.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransferResponse {
    
    @JsonProperty("transaction_id")
    private String transactionId;
    
    @JsonProperty("idempotency_key")
    private String idempotencyKey;
    
    private String status;
    
    private String message;
}
