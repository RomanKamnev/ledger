package com.ledger.balance.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.math.BigDecimal;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class JournalCdcEvent {
    
    @JsonProperty("offset")
    private Long offset;
    
    @JsonProperty("transaction_id")
    private String transactionId;
    
    @JsonProperty("idempotency_key")
    private String idempotencyKey;
    
    @JsonProperty("account_id")
    private String accountId;
    
    @JsonProperty("entry_type")
    private String entryType;
    
    @JsonProperty("amount")
    private String amount;  // String to preserve precision from Debezium
    
    @JsonProperty("currency")
    private String currency;
    
    @JsonProperty("created_at")
    private Long createdAt;
    
    // Debezium metadata
    @JsonProperty("__op")
    private String operation;
    
    @JsonProperty("__source_ts_ms")
    private Long sourceTimestamp;
    
    @JsonProperty("__txId")
    private String txId;
    
    public BigDecimal getAmountAsDecimal() {
        return new BigDecimal(amount);
    }
}
