package com.ledger.balance.service;

import com.ledger.balance.model.AccountBalance;
import com.ledger.balance.model.JournalCdcEvent;
import com.ledger.balance.repository.BalanceRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Optional;

@Service
@Slf4j
public class BalanceProjectionService {
    
    private final BalanceRepository balanceRepository;
    private final Counter balanceUpdatesCounter;
    private final Counter balanceConflictsCounter;
    
    public BalanceProjectionService(
            BalanceRepository balanceRepository,
            MeterRegistry meterRegistry) {
        this.balanceRepository = balanceRepository;
        this.balanceUpdatesCounter = Counter.builder("balance.updates")
                .description("Number of balance updates")
                .register(meterRegistry);
        this.balanceConflictsCounter = Counter.builder("balance.conflicts")
                .description("Number of version conflicts")
                .register(meterRegistry);
    }
    
    /**
     * Process CDC event and update balance projection.
     * Implements idempotency via offset tracking and optimistic locking.
     */
    @Transactional
    public void processJournalEvent(JournalCdcEvent event) {
        log.info("Processing CDC event: offset={}, account={}, type={}, amount={}",
                event.getOffset(), event.getAccountId(), event.getEntryType(), event.getAmount());
        
        // Calculate balance delta based on entry type
        BigDecimal balanceDelta = calculateBalanceDelta(event);
        
        // Get current balance or create new one
        Optional<AccountBalance> currentBalance = balanceRepository.findByAccountId(event.getAccountId());
        
        AccountBalance balance;
        if (currentBalance.isEmpty()) {
            // First entry for this account. If another thread inserts first, fall through to update path
            boolean inserted = balanceRepository.insertBalance(
                    event.getAccountId(),
                    balanceDelta,
                    event.getCurrency(),
                    event.getOffset());

            if (inserted) {
                balanceUpdatesCounter.increment();
                return;
            }

            // Another thread inserted concurrently; re-read current state and continue with update logic
            currentBalance = balanceRepository.findByAccountId(event.getAccountId());
            if (currentBalance.isEmpty()) {
                throw new IllegalStateException("Failed to load balance after insert race for account " + event.getAccountId());
            }
        }

        balance = currentBalance.get();
        
        // Check if we've already processed this offset (idempotency)
        if (balance.getLastOffset() >= event.getOffset()) {
            log.info("Skipping already processed event: offset={}, lastOffset={}",
                    event.getOffset(), balance.getLastOffset());
            return;
        }
        
        // Update balance with optimistic locking
        boolean updated = balanceRepository.updateBalance(
                event.getAccountId(),
                balanceDelta,
                event.getCurrency(),
                event.getOffset(),
                balance.getVersion());
        
        if (updated) {
            balanceUpdatesCounter.increment();
            log.info("Updated balance: account={}, delta={}, newOffset={}",
                    event.getAccountId(), balanceDelta, event.getOffset());
        } else {
            balanceConflictsCounter.increment();
            log.warn("Balance update conflict, will retry: account={}, offset={}",
                    event.getAccountId(), event.getOffset());
            // Re-throw to trigger Kafka retry
            throw new RuntimeException("Balance update conflict, will retry");
        }
    }
    
    /**
     * Calculate balance delta from journal entry.
     * CREDIT increases balance, DEBIT decreases balance.
     */
    private BigDecimal calculateBalanceDelta(JournalCdcEvent event) {
        BigDecimal amount = event.getAmountAsDecimal();
        
        return switch (event.getEntryType()) {
            case "CREDIT" -> amount;
            case "DEBIT" -> amount.negate();
            default -> throw new IllegalArgumentException("Unknown entry type: " + event.getEntryType());
        };
    }
    
    /**
     * Replay all events for an account to rebuild balance.
     * Used for recovery or verification.
     */
    @Transactional
    public void rebuildBalance(String accountId) {
        log.info("Rebuilding balance for account: {}", accountId);
        BigDecimal recalculated = balanceRepository.recalculateBalance(accountId);
        log.info("Recalculated balance for {}: {}", accountId, recalculated);
    }
}
