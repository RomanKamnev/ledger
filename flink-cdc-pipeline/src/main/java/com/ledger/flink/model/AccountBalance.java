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
 * Account Balance projection for CockroachDB
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountBalance implements Serializable {

    private UUID accountId;
    private BigDecimal availableBalance;
    private BigDecimal pendingBalance;
    private BigDecimal reservedBalance;
    private Long lastEntryId;
    private Instant lastUpdatedAt;
    private Long version;

    /**
     * Apply a ledger entry to this balance
     */
    public void applyEntry(LedgerEntry entry) {
        if (entry == null) {
            return;
        }

        // Update last entry ID
        if (entry.getEntryId() != null &&
            (this.lastEntryId == null || entry.getEntryId() > this.lastEntryId)) {
            this.lastEntryId = entry.getEntryId();
        }

        // Update timestamp
        if (entry.getCreatedAt() != null) {
            this.lastUpdatedAt = entry.getCreatedAt();
        }

        // Increment version
        this.version = (this.version == null ? 0L : this.version) + 1;

        // Apply balance changes based on entry type and status
        BigDecimal amount = entry.getAmount();
        if (amount == null) {
            return;
        }

        switch (entry.getEntryType().toUpperCase()) {
            case "CREDIT":
                if (entry.isPending()) {
                    this.pendingBalance = this.pendingBalance.add(amount);
                } else {
                    this.availableBalance = this.availableBalance.add(amount);
                }
                break;

            case "DEBIT":
                if (entry.isPending()) {
                    this.pendingBalance = this.pendingBalance.subtract(amount);
                } else {
                    this.availableBalance = this.availableBalance.subtract(amount);
                }
                break;

            case "RESERVE":
                // Move from available to reserved
                this.availableBalance = this.availableBalance.subtract(amount);
                this.reservedBalance = this.reservedBalance.add(amount);
                break;

            case "RELEASE":
                // Move from reserved back to available
                this.reservedBalance = this.reservedBalance.subtract(amount);
                this.availableBalance = this.availableBalance.add(amount);
                break;
        }
    }

    /**
     * Create initial balance for new account
     */
    public static AccountBalance initial(UUID accountId) {
        return AccountBalance.builder()
            .accountId(accountId)
            .availableBalance(BigDecimal.ZERO)
            .pendingBalance(BigDecimal.ZERO)
            .reservedBalance(BigDecimal.ZERO)
            .lastEntryId(0L)
            .lastUpdatedAt(Instant.now())
            .version(0L)
            .build();
    }
}