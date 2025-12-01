package com.ledger.balance;

import com.ledger.balance.model.AccountBalance;
import com.ledger.balance.model.JournalCdcEvent;
import com.ledger.balance.repository.BalanceRepository;
import com.ledger.balance.service.BalanceProjectionService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for Balance Projection Service
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:postgresql://localhost:5432/ledger_db",
        "spring.kafka.bootstrap-servers=localhost:29092"
})
class BalanceProjectionTest {
    
    @Autowired
    private BalanceProjectionService balanceProjectionService;
    
    @Autowired
    private BalanceRepository balanceRepository;
    
    /**
     * Test: Process CREDIT event
     */
    @Test
    @Transactional
    void testProcessCreditEvent() {
        String accountId = "TEST_ACC_" + UUID.randomUUID();
        
        JournalCdcEvent event = createTestEvent(accountId, "CREDIT", "100.00", 1L);
        
        balanceProjectionService.processJournalEvent(event);
        
        Optional<AccountBalance> balance = balanceRepository.findByAccountId(accountId);
        assertTrue(balance.isPresent());
        assertEquals(new BigDecimal("100.00"), balance.get().getBalance());
    }
    
    /**
     * Test: Process DEBIT event
     */
    @Test
    @Transactional
    void testProcessDebitEvent() {
        String accountId = "TEST_ACC_" + UUID.randomUUID();
        
        // First credit 100
        JournalCdcEvent creditEvent = createTestEvent(accountId, "CREDIT", "100.00", 1L);
        balanceProjectionService.processJournalEvent(creditEvent);
        
        // Then debit 30
        JournalCdcEvent debitEvent = createTestEvent(accountId, "DEBIT", "30.00", 2L);
        balanceProjectionService.processJournalEvent(debitEvent);
        
        Optional<AccountBalance> balance = balanceRepository.findByAccountId(accountId);
        assertTrue(balance.isPresent());
        assertEquals(new BigDecimal("70.00"), balance.get().getBalance());
    }
    
    /**
     * Test: Idempotency - duplicate CDC events should be ignored
     */
    @Test
    @Transactional
    void testCdcIdempotency() {
        String accountId = "TEST_ACC_" + UUID.randomUUID();
        
        JournalCdcEvent event = createTestEvent(accountId, "CREDIT", "100.00", 1L);
        
        // Process first time
        balanceProjectionService.processJournalEvent(event);
        
        Optional<AccountBalance> balance1 = balanceRepository.findByAccountId(accountId);
        assertTrue(balance1.isPresent());
        assertEquals(new BigDecimal("100.00"), balance1.get().getBalance());
        
        // Process same event again (same offset)
        balanceProjectionService.processJournalEvent(event);
        
        // Balance should remain the same (not doubled)
        Optional<AccountBalance> balance2 = balanceRepository.findByAccountId(accountId);
        assertTrue(balance2.isPresent());
        assertEquals(new BigDecimal("100.00"), balance2.get().getBalance());
    }
    
    /**
     * Test: Balance calculation from journal
     */
    @Test
    @Transactional
    void testBalanceCalculation() {
        String accountId = "TEST_ACC_" + UUID.randomUUID();
        
        // Insert test data directly into journal
        // Then recalculate balance
        
        // Create initial balance
        balanceRepository.insertBalance(accountId, BigDecimal.ZERO, "USD", 0L);
        
        // Process multiple events
        balanceProjectionService.processJournalEvent(
                createTestEvent(accountId, "CREDIT", "100.00", 1L));
        balanceProjectionService.processJournalEvent(
                createTestEvent(accountId, "DEBIT", "30.00", 2L));
        balanceProjectionService.processJournalEvent(
                createTestEvent(accountId, "CREDIT", "50.00", 3L));
        
        Optional<AccountBalance> balance = balanceRepository.findByAccountId(accountId);
        assertTrue(balance.isPresent());
        
        // Expected: 100 - 30 + 50 = 120
        assertEquals(new BigDecimal("120.00"), balance.get().getBalance());
    }
    
    private JournalCdcEvent createTestEvent(String accountId, String entryType, String amount, Long offset) {
        JournalCdcEvent event = new JournalCdcEvent();
        event.setOffset(offset);
        event.setTransactionId(UUID.randomUUID().toString());
        event.setIdempotencyKey("TEST_" + UUID.randomUUID());
        event.setAccountId(accountId);
        event.setEntryType(entryType);
        event.setAmount(amount);
        event.setCurrency("USD");
        event.setCreatedAt(System.currentTimeMillis());
        return event;
    }
}
