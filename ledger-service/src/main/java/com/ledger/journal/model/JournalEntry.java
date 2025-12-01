package com.ledger.journal.model;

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
public class JournalEntry {
    private Long offset;
    private UUID transactionId;
    private String idempotencyKey;
    private String requestHash;
    private String accountId;
    private EntryType entryType;
    private BigDecimal amount;
    private String currency;
    private String description;
    private String metadata;
    private Instant createdAt;
}
