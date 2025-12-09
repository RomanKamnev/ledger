package com.ledger.balance.controller;

import com.ledger.balance.repository.CrdbBalanceRepository;
import com.ledger.balance.repository.CrdbBalanceRepository.AccountBalanceProjection;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/**
 * REST controller for balance queries.
 *
 * Reads from CockroachDB (Flink-projected data) for fast, distributed queries.
 * Supports read-after-write consistency via version tracking.
 */
@RestController
@RequestMapping("/api/v1/balance")
@RequiredArgsConstructor
@Slf4j
public class BalanceQueryController {

    private final CrdbBalanceRepository crdbBalanceRepository;

    /**
     * Get account balance (eventually consistent)
     *
     * @param accountId Account ID
     * @return Balance projection from CRDB
     */
    @GetMapping("/{accountId}")
    public ResponseEntity<BalanceResponse> getBalance(@PathVariable UUID accountId) {
        log.debug("Query balance for account: {}", accountId);

        return crdbBalanceRepository.findByAccountId(accountId)
            .map(this::toBalanceResponse)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }

    /**
     * Get account balance with minimum version (read-after-write consistency)
     *
     * Client sends X-Min-Version header with version from write response.
     * If CRDB projection hasn't reached that version yet, returns 425 Too Early.
     *
     * @param accountId Account ID
     * @param minVersion Minimum version required
     * @return Balance if version met, 425 if not yet updated
     */
    @GetMapping("/{accountId}/consistent")
    public ResponseEntity<BalanceResponse> getBalanceConsistent(
        @PathVariable UUID accountId,
        @RequestHeader(value = "X-Min-Version", required = false) Long minVersion
    ) {
        log.debug("Query consistent balance for account: {}, minVersion: {}", accountId, minVersion);

        if (minVersion == null) {
            // No version requirement, treat as regular query
            return getBalance(accountId);
        }

        return crdbBalanceRepository.findByAccountIdWithVersion(accountId, minVersion)
            .map(this::toBalanceResponse)
            .map(ResponseEntity::ok)
            .orElseGet(() -> {
                log.warn("CRDB projection behind for account {}, expected version >= {}", accountId, minVersion);
                // HTTP 425 Too Early - projection not ready yet
                return ResponseEntity.status(425).build();
            });
    }

    private BalanceResponse toBalanceResponse(AccountBalanceProjection projection) {
        return BalanceResponse.builder()
            .accountId(projection.getAccountId())
            .availableBalance(projection.getAvailableBalance())
            .pendingBalance(projection.getPendingBalance())
            .reservedBalance(projection.getReservedBalance())
            .totalBalance(projection.getTotalBalance())
            .lastEntryId(projection.getLastEntryId())
            .lastUpdatedAt(projection.getLastUpdatedAt())
            .version(projection.getVersion())
            .build();
    }

    @lombok.Data
    @lombok.Builder
    public static class BalanceResponse {
        private UUID accountId;
        private java.math.BigDecimal availableBalance;
        private java.math.BigDecimal pendingBalance;
        private java.math.BigDecimal reservedBalance;
        private java.math.BigDecimal totalBalance;
        private Long lastEntryId;
        private java.time.Instant lastUpdatedAt;
        private Long version;
    }
}