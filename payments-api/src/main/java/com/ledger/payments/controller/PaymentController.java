package com.ledger.payments.controller;

import com.ledger.payments.exception.KafkaPublishException;
import com.ledger.payments.model.TransferRequest;
import com.ledger.payments.model.TransferResponse;
import com.ledger.payments.service.PaymentCommandService;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

@RestController
@RequestMapping("/api/v1/payments")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Payments", description = "Payment operations")
public class PaymentController {

    private final PaymentCommandService paymentCommandService;
    private static final String GENERIC_ERROR_MESSAGE = "Payment service temporarily unavailable. Please try again later.";

    @PostMapping("/transfer")
    @Operation(summary = "Initiate a transfer between accounts",
            description = "Submit a payment transfer command. Protected by rate limiter (100 req/s)")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "202", description = "Transfer accepted for processing"),
            @ApiResponse(responseCode = "429", description = "Too many requests - rate limit exceeded"),
            @ApiResponse(responseCode = "500", description = "Internal server error"),
            @ApiResponse(responseCode = "503", description = "Service unavailable - circuit breaker open")
    })
    @RateLimiter(name = "payment-api", fallbackMethod = "rateLimitFallback")
    public CompletableFuture<ResponseEntity<TransferResponse>> transfer(
            @Valid @RequestBody TransferRequest request) {
        
        log.info("Received transfer request: from={}, to={}, amount={} {}, idempotencyKey={}",
                request.getFromAccount(),
                request.getToAccount(),
                request.getAmount(),
                request.getCurrency(),
                request.getIdempotencyKey());
        
        return paymentCommandService.sendTransferCommand(request)
                .thenApply(response -> {
                    // Map response status to HTTP status codes
                    if ("ACCEPTED".equals(response.getStatus())) {
                        return ResponseEntity.accepted().body(response);
                    } else if ("SERVICE_UNAVAILABLE".equals(response.getStatus())) {
                        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(response);
                    } else {
                        // FIXED: Internal errors should return HTTP 500, not 400
                        // HTTP 400 implies client error, causing clients to stop retrying
                        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
                    }
                })
                .exceptionally(ex -> {
                    // CRITICAL: Handle exceptions thrown by PaymentCommandService
                    // This allows proper error responses when Circuit Breaker is triggered
                    Throwable cause = ex instanceof CompletionException ? ex.getCause() : ex;

                    log.error("Failed to process transfer request: {}", cause.getMessage(), cause);

                    if (cause instanceof KafkaPublishException kafkaEx) {
                        // Kafka publish failed - return HTTP 500
                        TransferResponse errorResponse = TransferResponse.builder()
                                .transactionId(kafkaEx.getTransactionId())
                                .idempotencyKey(kafkaEx.getIdempotencyKey())
                                .status("FAILED")
                                .message(GENERIC_ERROR_MESSAGE)
                                .build();
                        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
                    } else {
                        // Unknown error - return HTTP 500
                        TransferResponse errorResponse = TransferResponse.builder()
                                .idempotencyKey(request.getIdempotencyKey())
                                .status("ERROR")
                                .message(GENERIC_ERROR_MESSAGE)
                                .build();
                        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
                    }
                });
    }

    /**
     * Fallback method when Rate Limiter rejects request.
     * Returns HTTP 429 Too Many Requests.
     */
    private CompletableFuture<ResponseEntity<TransferResponse>> rateLimitFallback(
            TransferRequest request,
            Exception ex) {

        log.warn("Rate limit exceeded for request: idempotencyKey={}", request.getIdempotencyKey());

        TransferResponse response = TransferResponse.builder()
                .idempotencyKey(request.getIdempotencyKey())
                .status("RATE_LIMITED")
                .message("Too many requests. Please try again later.")
                .build();

        return CompletableFuture.completedFuture(
                ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body(response)
        );
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("OK");
    }
}
