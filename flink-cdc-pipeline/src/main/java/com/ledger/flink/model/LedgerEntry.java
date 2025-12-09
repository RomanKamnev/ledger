package com.ledger.flink.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Ledger Entry model from PostgreSQL
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LedgerEntry implements Serializable {

    private Long entryId;
    private UUID idempotencyKey;
    private UUID accountId;
    private BigDecimal amount;
    private String entryType; // DEBIT, CREDIT, RESERVE, RELEASE
    private String status; // PENDING, COMPLETED, FAILED
    private UUID transactionId;
    private String description;
    private Instant createdAt;
    private Instant updatedAt;

    /**
     * Get the signed amount based on entry type
     */
    public BigDecimal getSignedAmount() {
        if (entryType == null) {
            return BigDecimal.ZERO;
        }

        switch (entryType.toUpperCase()) {
            case "CREDIT":
                return amount;
            case "DEBIT":
                return amount.negate();
            case "RESERVE":
                return BigDecimal.ZERO; // reserves don't affect available balance immediately
            case "RELEASE":
                return BigDecimal.ZERO;
            default:
                return BigDecimal.ZERO;
        }
    }

    /**
     * Check if this entry affects pending balance
     */
    public boolean isPending() {
        return "PENDING".equalsIgnoreCase(status);
    }

    /**
     * Check if this is a reserve operation
     */
    public boolean isReserve() {
        return "RESERVE".equalsIgnoreCase(entryType);
    }

    /**
     * Check if this is a release operation
     */
    public boolean isRelease() {
        return "RELEASE".equalsIgnoreCase(entryType);
    }
}