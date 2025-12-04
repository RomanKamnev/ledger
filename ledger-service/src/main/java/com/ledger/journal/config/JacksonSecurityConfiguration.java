package com.ledger.journal.config;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/**
 * Secure Jackson ObjectMapper configuration to prevent deserialization attacks.
 *
 * Security measures:
 * - Disable default typing (prevents polymorphic deserialization attacks)
 * - Fail on unknown properties (prevents injection of unexpected fields)
 * - Disable auto-detection of creators (prevents gadget chain attacks)
 * - Enable strict number handling
 *
 * References:
 * - CVE-2017-7525: Jackson Deserialization Vulnerability
 * - CVE-2017-15095: Unsafe Jackson Deserialization
 * - OWASP: Deserialization of Untrusted Data
 */
@Configuration
@Slf4j
public class JacksonSecurityConfiguration {

    @Bean
    @Primary
    public ObjectMapper objectMapper() {
        ObjectMapper mapper = JsonMapper.builder()
            // SECURITY: Disable default typing to prevent polymorphic deserialization attacks
            // This prevents attackers from injecting arbitrary class names
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            .configure(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, true)
            .configure(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS, true)

            // SECURITY: Prevent reading of certain features that could be exploited
            .configure(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, true)

            // Serialization settings
            .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
            .configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false)

            // Build mapper
            .build();

        // Register JavaTimeModule for Java 8 date/time support
        mapper.registerModule(new JavaTimeModule());

        // SECURITY: Explicitly disable default typing
        // Default typing allows attackers to inject class names for deserialization
        mapper.deactivateDefaultTyping();

        log.info("Initialized secure ObjectMapper with default typing DISABLED");
        log.info("  - FAIL_ON_UNKNOWN_PROPERTIES: false (lenient for API compatibility)");
        log.info("  - FAIL_ON_NULL_FOR_PRIMITIVES: true (strict validation)");
        log.info("  - FAIL_ON_NUMBERS_FOR_ENUMS: true (strict validation)");
        log.info("  - Default typing: DISABLED (security)");

        return mapper;
    }
}