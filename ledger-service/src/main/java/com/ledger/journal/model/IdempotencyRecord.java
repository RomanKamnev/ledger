package com.ledger.journal.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class IdempotencyRecord {
    private String idempotencyKey;
    private String requestHash;
    private String responseJson;
    private String status;
    private Instant createdAt;
    private Instant updatedAt;
}
