package com.ledger.payments.controller;

import com.ledger.payments.model.TransferRequest;
import com.ledger.payments.model.TransferResponse;
import com.ledger.payments.service.PaymentCommandService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/v1/payments")
@RequiredArgsConstructor
@Slf4j
@Tag(name = "Payments", description = "Payment operations")
public class PaymentController {
    
    private final PaymentCommandService paymentCommandService;
    
    @PostMapping("/transfer")
    @Operation(summary = "Initiate a transfer between accounts")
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
                    if ("ACCEPTED".equals(response.getStatus())) {
                        return ResponseEntity.accepted().body(response);
                    } else if ("FAILED".equals(response.getStatus())) {
                        return ResponseEntity.internalServerError().body(response);
                    } else {
                        return ResponseEntity.badRequest().body(response);
                    }
                });
    }
    
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("OK");
    }
}
