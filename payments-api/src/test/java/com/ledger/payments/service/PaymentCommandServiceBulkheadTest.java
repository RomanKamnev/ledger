package com.ledger.payments.service;

import com.ledger.payments.model.TransferCommand;
import com.ledger.payments.model.TransferRequest;
import com.ledger.payments.model.TransferResponse;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * Integration tests for Bulkhead on PaymentCommandService.
 *
 * Tests verify that:
 * 1. Bulkhead allows concurrent calls up to max limit (50)
 * 2. Bulkhead rejects calls exceeding max concurrent limit
 * 3. Fallback method is invoked when bulkhead is FULL
 * 4. Bulkhead releases permits after calls complete
 */
@SpringBootTest
@TestPropertySource(properties = {
    "resilience4j.bulkhead.instances.payment-operations.max-concurrent-calls=5",
    "resilience4j.bulkhead.instances.payment-operations.max-wait-duration=0ms"
})
class PaymentCommandServiceBulkheadTest {

    @Autowired
    private PaymentCommandService paymentCommandService;

    @Autowired
    private BulkheadRegistry bulkheadRegistry;

    @MockBean
    private KafkaTemplate<String, TransferCommand> kafkaTemplate;

    private Bulkhead bulkhead;

    @BeforeEach
    void setUp() {
        bulkhead = bulkheadRegistry.bulkhead("payment-operations");
        // Reset bulkhead metrics
        while (bulkhead.getMetrics().getAvailableConcurrentCalls() < 5) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void shouldAllowConcurrentCallsUpToMaxLimit() throws Exception {
        // Given - Mock slow Kafka send (500ms delay)
        CountDownLatch latch = new CountDownLatch(5);
        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenAnswer(invocation -> {
                    CompletableFuture<SendResult<String, TransferCommand>> future = new CompletableFuture<>();
                    new Thread(() -> {
                        try {
                            Thread.sleep(500); // Simulate slow operation
                            SendResult<String, TransferCommand> result = MockSendResult.create();
                            future.complete(result);
                            latch.countDown();
                        } catch (Exception e) {
                            future.completeExceptionally(e);
                        }
                    }).start();
                    return future;
                });

        ExecutorService executor = Executors.newFixedThreadPool(5);
        List<CompletableFuture<TransferResponse>> futures = new ArrayList<>();

        // When - Submit 5 concurrent requests (at max limit)
        for (int i = 0; i < 5; i++) {
            final int index = i;
            CompletableFuture<TransferResponse> future = CompletableFuture.supplyAsync(() -> {
                try {
                    TransferRequest request = createTransferRequest("test-bulk-" + index);
                    return paymentCommandService.sendTransferCommand(request).get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }, executor);
            futures.add(future);
        }

        // Give time for all requests to enter bulkhead
        Thread.sleep(100);

        // Then - All 5 requests should be processing (available permits = 0)
        assertThat(bulkhead.getMetrics().getAvailableConcurrentCalls()).isEqualTo(0);

        // Wait for all to complete
        latch.await(2, TimeUnit.SECONDS);
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(3, TimeUnit.SECONDS);

        // All should succeed
        for (CompletableFuture<TransferResponse> future : futures) {
            TransferResponse response = future.get();
            assertThat(response.getStatus()).isEqualTo("ACCEPTED");
        }

        executor.shutdown();
    }

    @Test
    void shouldRejectCallsExceedingMaxConcurrentLimit() throws Exception {
        // Given - Mock very slow Kafka send (2 seconds delay) to keep bulkhead full
        CountDownLatch blockingLatch = new CountDownLatch(1);
        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenAnswer(invocation -> {
                    CompletableFuture<SendResult<String, TransferCommand>> future = new CompletableFuture<>();
                    new Thread(() -> {
                        try {
                            blockingLatch.await(5, TimeUnit.SECONDS); // Block until released
                            SendResult<String, TransferCommand> result = MockSendResult.create();
                            future.complete(result);
                        } catch (Exception e) {
                            future.completeExceptionally(e);
                        }
                    }).start();
                    return future;
                });

        ExecutorService executor = Executors.newFixedThreadPool(10);
        List<CompletableFuture<TransferResponse>> futures = new ArrayList<>();

        // When - Submit 5 requests to fill bulkhead
        for (int i = 0; i < 5; i++) {
            final int index = i;
            CompletableFuture<TransferResponse> future = CompletableFuture.supplyAsync(() -> {
                try {
                    TransferRequest request = createTransferRequest("test-fill-" + index);
                    return paymentCommandService.sendTransferCommand(request).get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }, executor);
            futures.add(future);
        }

        // Give time for bulkhead to fill
        Thread.sleep(200);

        // Then - Bulkhead should be full (0 available permits)
        assertThat(bulkhead.getMetrics().getAvailableConcurrentCalls()).isEqualTo(0);

        // When - Try 6th request (should be rejected by bulkhead)
        TransferRequest request = createTransferRequest("test-reject-1");
        CompletableFuture<TransferResponse> rejectedFuture = paymentCommandService.sendTransferCommand(request);
        TransferResponse rejectedResponse = rejectedFuture.get(1, TimeUnit.SECONDS);

        // Then - Should receive fallback response with SERVICE_UNAVAILABLE
        assertThat(rejectedResponse.getStatus()).isEqualTo("SERVICE_UNAVAILABLE");
        assertThat(rejectedResponse.getMessage()).contains("temporarily unavailable");

        // Cleanup - Release blocking requests
        blockingLatch.countDown();
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void shouldInvokeFallbackWhenBulkheadIsFull() throws Exception {
        // Given - Fill bulkhead completely
        CountDownLatch blockingLatch = new CountDownLatch(1);
        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenAnswer(invocation -> {
                    CompletableFuture<SendResult<String, TransferCommand>> future = new CompletableFuture<>();
                    new Thread(() -> {
                        try {
                            blockingLatch.await(5, TimeUnit.SECONDS);
                            SendResult<String, TransferCommand> result = MockSendResult.create();
                            future.complete(result);
                        } catch (Exception e) {
                            future.completeExceptionally(e);
                        }
                    }).start();
                    return future;
                });

        ExecutorService executor = Executors.newFixedThreadPool(6);

        // Fill bulkhead with 5 blocking requests
        for (int i = 0; i < 5; i++) {
            final int index = i;
            executor.submit(() -> {
                try {
                    TransferRequest req = createTransferRequest("test-fallback-fill-" + index);
                    paymentCommandService.sendTransferCommand(req).get();
                } catch (Exception e) {
                    // Ignore
                }
            });
        }

        Thread.sleep(200); // Wait for bulkhead to fill

        // When - Try additional request that will trigger fallback
        TransferRequest request = createTransferRequest("test-fallback-trigger");
        CompletableFuture<TransferResponse> response = paymentCommandService.sendTransferCommand(request);
        TransferResponse result = response.get(1, TimeUnit.SECONDS);

        // Then - Should get fallback response
        assertThat(result).isNotNull();
        assertThat(result.getStatus()).isEqualTo("SERVICE_UNAVAILABLE");
        assertThat(result.getMessage()).contains("Payment service temporarily unavailable");
        assertThat(result.getMessage()).contains("retry in 30 seconds");
        assertThat(result.getIdempotencyKey()).isEqualTo("test-fallback-trigger");
        assertThat(result.getTransactionId()).isNull();

        // Cleanup
        blockingLatch.countDown();
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void shouldReleasePermitsAfterCallsComplete() throws Exception {
        // Given - Mock fast Kafka send
        SendResult<String, TransferCommand> sendResult = MockSendResult.create();
        when(kafkaTemplate.send(anyString(), anyString(), any(TransferCommand.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        TransferRequest request = createTransferRequest("test-release");

        // When - Make 3 sequential calls
        for (int i = 0; i < 3; i++) {
            CompletableFuture<TransferResponse> response = paymentCommandService.sendTransferCommand(request);
            response.get(1, TimeUnit.SECONDS);
        }

        // Then - All permits should be released (5 available)
        Thread.sleep(100); // Give time for cleanup
        assertThat(bulkhead.getMetrics().getAvailableConcurrentCalls()).isEqualTo(5);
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