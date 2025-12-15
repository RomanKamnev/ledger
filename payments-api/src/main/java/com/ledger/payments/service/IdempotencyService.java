package com.ledger.payments.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

/**
 * Service for handling idempotency keys using Redis.
 *
 * Idempotency keys ensure that duplicate requests (e.g., retries)
 * don't result in duplicate operations.
 *
 * Flow:
 * 1. Client sends request with X-Idempotency-Key header
 * 2. Check Redis cache for existing result
 * 3. If found → return cached result
 * 4. If not found → process request, cache result
 *
 * TTL: 24 hours (configurable)
 */
@Service
@Slf4j
public class IdempotencyService {

    private static final String IDEMPOTENCY_KEY_PREFIX = "idempotency:";
    private static final Duration DEFAULT_TTL = Duration.ofHours(24);

    private final RedisTemplate<String, String> redisTemplate;
    private final ObjectMapper objectMapper;

    public IdempotencyService(@Qualifier("stringRedisTemplate") RedisTemplate<String, String> redisTemplate,
                              ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Check if an idempotency key exists and return cached result
     */
    public <T> Optional<T> getCachedResult(UUID idempotencyKey, Class<T> resultClass) {
        if (idempotencyKey == null) {
            return Optional.empty();
        }

        String key = buildKey(idempotencyKey);
        String cachedJson = redisTemplate.opsForValue().get(key);

        if (cachedJson != null) {
            log.info("Idempotency key {} found in cache, returning cached result", idempotencyKey);
            try {
                T result = objectMapper.readValue(cachedJson, resultClass);
                return Optional.of(result);
            } catch (JsonProcessingException e) {
                log.error("Failed to deserialize cached result for key {}", idempotencyKey, e);
                return Optional.empty();
            }
        }

        return Optional.empty();
    }

    /**
     * Cache a result with an idempotency key
     */
    public <T> void cacheResult(UUID idempotencyKey, T result) {
        if (idempotencyKey == null) {
            log.warn("Attempted to cache result with null idempotency key");
            return;
        }

        String key = buildKey(idempotencyKey);
        try {
            String json = objectMapper.writeValueAsString(result);
            redisTemplate.opsForValue().set(key, json, DEFAULT_TTL);
            log.debug("Cached result for idempotency key {} with TTL {}", idempotencyKey, DEFAULT_TTL);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize result for idempotency key {}", idempotencyKey, e);
        }
    }

    /**
     * Try to acquire a lock for processing this idempotency key.
     * Returns true if lock acquired (first request), false if already processing.
     *
     * This prevents concurrent requests with the same idempotency key.
     */
    public boolean tryAcquireLock(UUID idempotencyKey) {
        if (idempotencyKey == null) {
            return true; // No idempotency key, allow processing
        }

        String lockKey = buildLockKey(idempotencyKey);
        Boolean acquired = redisTemplate.opsForValue()
            .setIfAbsent(lockKey, "processing", Duration.ofMinutes(5));

        if (Boolean.TRUE.equals(acquired)) {
            log.debug("Acquired processing lock for idempotency key {}", idempotencyKey);
            return true;
        } else {
            log.warn("Concurrent request detected for idempotency key {}", idempotencyKey);
            return false;
        }
    }

    /**
     * Release the processing lock (after result is cached)
     */
    public void releaseLock(UUID idempotencyKey) {
        if (idempotencyKey == null) {
            return;
        }

        String lockKey = buildLockKey(idempotencyKey);
        redisTemplate.delete(lockKey);
        log.debug("Released processing lock for idempotency key {}", idempotencyKey);
    }

    /**
     * Delete cached result (for testing or error scenarios)
     */
    public void invalidate(UUID idempotencyKey) {
        if (idempotencyKey == null) {
            return;
        }

        String key = buildKey(idempotencyKey);
        redisTemplate.delete(key);
        log.debug("Invalidated idempotency key {}", idempotencyKey);
    }

    private String buildKey(UUID idempotencyKey) {
        return IDEMPOTENCY_KEY_PREFIX + idempotencyKey.toString();
    }

    private String buildLockKey(UUID idempotencyKey) {
        return IDEMPOTENCY_KEY_PREFIX + "lock:" + idempotencyKey.toString();
    }
}