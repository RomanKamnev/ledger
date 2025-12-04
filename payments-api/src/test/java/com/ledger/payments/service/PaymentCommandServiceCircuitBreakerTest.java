package com.ledger.payments.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.payments.model.TransferCommand;
import com.ledger.payments.model.TransferRequest;
import com.ledger.payments.model.TransferResponse;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * Integration tests for Circuit Breaker on PaymentCommandService.
 *
 * Tests verify that:
 * 1. Circuit breaker opens after threshold failures (50% of 10 calls)
 * 2. Fallback method is invoked when circuit is OPEN
 * 3. Circuit breaker transitions to HALF_OPEN after wait duration
 * 4. Circuit breaker closes after successful calls in HALF_OPEN state
 */
@SpringBootTest
@TestPropertySource(properties = {
    "resilience4j.circuitbreaker.instances.kafka-producer.sliding-window-size=10",
    "resilience4j.circuitbreaker.instances.kafka-producer.minimum-number-of-calls=5",
    "resilience4j.circuitbreaker.instances.kafka-producer.failure-rate-threshold=50",
    "resilience4j.circuitbreaker.instances.kafka-producer.wait-duration-in-open-state=2s",
    "resilience4j.circuitbreaker.instances.kafka-producer.permitted-number-of-calls-in-half-open-state=3",
    "resilience4j.circuitbreaker.instances.kafka-producer.automatic-transition-from-open-to-half-open-enabled=true"
})
class PaymentCommandServiceCircuitBreakerTest {

    @Autowired
    private PaymentCommandService paymentCommandService;

    @Autowired
    private CircuitBreakerRegistry circuitBreakerRegistry;

    @MockBean
    private KafkaTemplate<String, TransferCommand> kafkaTemplate;

    private CircuitBreaker circuitBreaker;

    @BeforeEach
    void setUp() {
        circuitBreaker = circuitBreakerRegistry.circuitBreaker("kafka-producer");
        circuitBreaker.reset(); // Reset to CLOSED state
    }

    @Test
    void shouldOpenCircuitBreakerAfterFailureThreshold() throws Exception {
        // Given - Mock Kafka to always fail
        CompletableFuture<SendResult<String, TransferCommand>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Kafka connection failed"));

        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenReturn(failedFuture);

        TransferRequest request = createTransferRequest("test-cb-1");

        // When - Send 6 requests (minimum 5 calls, 100% failure rate > 50% threshold)
        for (int i = 0; i < 6; i++) {
            CompletableFuture<TransferResponse> response = paymentCommandService.sendTransferCommand(request);
            response.get(1, TimeUnit.SECONDS); // Wait for completion
        }

        // Then - Circuit breaker should be OPEN
        await().atMost(2, TimeUnit.SECONDS)
                .untilAsserted(() ->
                    assertThat(circuitBreaker.getState())
                        .isEqualTo(CircuitBreaker.State.OPEN)
                );
    }

    @Test
    void shouldInvokeFallbackWhenCircuitBreakerIsOpen() throws Exception {
        // Given - Force circuit breaker to OPEN state
        circuitBreaker.transitionToOpenState();

        TransferRequest request = createTransferRequest("test-cb-fallback");

        // When - Call service with OPEN circuit breaker
        CompletableFuture<TransferResponse> response = paymentCommandService.sendTransferCommand(request);
        TransferResponse result = response.get(1, TimeUnit.SECONDS);

        // Then - Should receive fallback response
        assertThat(result).isNotNull();
        assertThat(result.getStatus()).isEqualTo("SERVICE_UNAVAILABLE");
        assertThat(result.getMessage()).contains("temporarily unavailable");
        assertThat(result.getMessage()).contains("retry in 30 seconds");
        assertThat(result.getIdempotencyKey()).isEqualTo("test-cb-fallback");
        assertThat(result.getTransactionId()).isNull(); // No transaction created in fallback
    }

    @Test
    void shouldTransitionToHalfOpenAfterWaitDuration() throws Exception {
        // Given - Open the circuit breaker
        circuitBreaker.transitionToOpenState();
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        // When - Wait for automatic transition to HALF_OPEN (2 seconds configured)
        await().atMost(3, TimeUnit.SECONDS)
                .untilAsserted(() ->
                    assertThat(circuitBreaker.getState())
                        .isEqualTo(CircuitBreaker.State.HALF_OPEN)
                );

        // Then - Circuit breaker should be in HALF_OPEN state
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
    }

    @Test
    void shouldCloseCircuitBreakerAfterSuccessfulCallsInHalfOpen() throws Exception {
        // Given - Mock successful Kafka send
        SendResult<String, TransferCommand> sendResult = MockSendResult.create();
        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        // Transition to HALF_OPEN
        circuitBreaker.transitionToOpenState();
        await().atMost(3, TimeUnit.SECONDS)
                .until(() -> circuitBreaker.getState() == CircuitBreaker.State.HALF_OPEN);

        TransferRequest request = createTransferRequest("test-cb-close");

        // When - Make 3 successful calls in HALF_OPEN (permitted number configured)
        for (int i = 0; i < 3; i++) {
            CompletableFuture<TransferResponse> response = paymentCommandService.sendTransferCommand(request);
            TransferResponse result = response.get(1, TimeUnit.SECONDS);
            assertThat(result.getStatus()).isEqualTo("ACCEPTED");
        }

        // Then - Circuit breaker should transition back to CLOSED
        await().atMost(2, TimeUnit.SECONDS)
                .untilAsserted(() ->
                    assertThat(circuitBreaker.getState())
                        .isEqualTo(CircuitBreaker.State.CLOSED)
                );
    }

    @Test
    void shouldKeepCircuitBreakerClosedOnSuccessfulCalls() throws Exception {
        // Given - Mock successful Kafka send
        SendResult<String, TransferCommand> sendResult = MockSendResult.create();
        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        TransferRequest request = createTransferRequest("test-cb-success");

        // When - Make 10 successful calls
        for (int i = 0; i < 10; i++) {
            CompletableFuture<TransferResponse> response = paymentCommandService.sendTransferCommand(request);
            TransferResponse result = response.get(1, TimeUnit.SECONDS);
            assertThat(result.getStatus()).isEqualTo("ACCEPTED");
        }

        // Then - Circuit breaker should remain CLOSED
        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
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

    /**
     * Helper class to create mock SendResult for Kafka.
     */
    private static class MockSendResult {
        @SuppressWarnings("unchecked")
        static SendResult<String, TransferCommand> create() {
            SendResult<String, TransferCommand> sendResult =
                (SendResult<String, TransferCommand>) org.mockito.Mockito.mock(SendResult.class);
            org.apache.kafka.clients.producer.RecordMetadata metadata =
                new org.apache.kafka.clients.producer.RecordMetadata(
                    new org.apache.kafka.common.TopicPartition("test-topic", 0),
                    0L, 0L, 0L, 0, 0
                );
            when(sendResult.getRecordMetadata()).thenReturn(metadata);
            return sendResult;
        }
    }
}