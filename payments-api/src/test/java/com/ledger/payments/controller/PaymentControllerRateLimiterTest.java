package com.ledger.payments.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.payments.model.TransferRequest;
import com.ledger.payments.model.TransferResponse;
import com.ledger.payments.service.PaymentCommandService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/**
 * Integration tests for Rate Limiter on PaymentController.
 *
 * Tests verify that:
 * 1. Requests within limit are accepted (202)
 * 2. Requests exceeding limit return 429 TOO_MANY_REQUESTS
 * 3. Rate limit fallback method is invoked correctly
 */
@WebMvcTest(PaymentController.class)
@TestPropertySource(properties = {
    "resilience4j.ratelimiter.instances.payment-api.limit-for-period=5",
    "resilience4j.ratelimiter.instances.payment-api.limit-refresh-period=1s",
    "resilience4j.ratelimiter.instances.payment-api.timeout-duration=0s"
})
class PaymentControllerRateLimiterTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private PaymentCommandService paymentCommandService;

    @Test
    void shouldAcceptRequestsWithinRateLimit() throws Exception {
        // Given
        TransferRequest request = createTransferRequest("test-key-1");
        TransferResponse response = TransferResponse.builder()
                .idempotencyKey("test-key-1")
                .transactionId("txn-123")
                .status("ACCEPTED")
                .message("Transfer command accepted")
                .build();

        when(paymentCommandService.sendTransferCommand(any()))
                .thenReturn(CompletableFuture.completedFuture(response));

        // When & Then - First 5 requests should succeed (within limit)
        for (int i = 0; i < 5; i++) {
            mockMvc.perform(post("/api/v1/payments/transfer")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.status").value("ACCEPTED"));
        }
    }

    @Test
    void shouldRejectRequestsExceedingRateLimit() throws Exception {
        // Given
        TransferRequest request = createTransferRequest("test-key-rate-limit");
        TransferResponse response = TransferResponse.builder()
                .idempotencyKey("test-key-rate-limit")
                .transactionId("txn-456")
                .status("ACCEPTED")
                .message("Transfer command accepted")
                .build();

        when(paymentCommandService.sendTransferCommand(any()))
                .thenReturn(CompletableFuture.completedFuture(response));

        // When - Send 5 requests (within limit)
        for (int i = 0; i < 5; i++) {
            mockMvc.perform(post("/api/v1/payments/transfer")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isAccepted());
        }

        // Then - 6th request should be rate limited (429)
        mockMvc.perform(post("/api/v1/payments/transfer")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.status").value("RATE_LIMITED"))
                .andExpect(jsonPath("$.message").value("Too many requests. Please try again later."))
                .andExpect(jsonPath("$.idempotencyKey").value("test-key-rate-limit"));
    }

    @Test
    void shouldReturnCorrectErrorStructureOnRateLimit() throws Exception {
        // Given
        TransferRequest request = createTransferRequest("test-key-structure");
        TransferResponse response = TransferResponse.builder()
                .idempotencyKey("test-key-structure")
                .transactionId("txn-789")
                .status("ACCEPTED")
                .build();

        when(paymentCommandService.sendTransferCommand(any()))
                .thenReturn(CompletableFuture.completedFuture(response));

        // Exhaust rate limit
        for (int i = 0; i < 5; i++) {
            mockMvc.perform(post("/api/v1/payments/transfer")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(request)))
                    .andExpect(status().isAccepted());
        }

        // When - Exceed limit
        mockMvc.perform(post("/api/v1/payments/transfer")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                // Then
                .andExpect(status().isTooManyRequests())
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.status").value("RATE_LIMITED"))
                .andExpect(jsonPath("$.message").exists())
                .andExpect(jsonPath("$.idempotencyKey").value("test-key-structure"))
                .andExpect(jsonPath("$.transactionId").doesNotExist()); // No transaction created
    }

    private TransferRequest createTransferRequest(String idempotencyKey) {
        return TransferRequest.builder()
                .idempotencyKey(idempotencyKey)
                .fromAccount("ACC001")
                .toAccount("ACC002")
                .amount(new BigDecimal("100.00"))
                .currency("USD")
                .description("Test transfer")
                .build();
    }
}