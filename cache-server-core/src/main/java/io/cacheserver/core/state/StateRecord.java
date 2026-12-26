package io.cacheserver.core.state;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/** Transport-neutral state envelope. Payloads remain opaque; applications own serialization and protection policies. */
public record StateRecord(
        String key,
        String tenantId,
        StateCategory category,
        long version,
        Instant createdAt,
        Instant expiresAt,
        Map<String, String> attributes) {

    public StateRecord {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(tenantId, "tenantId must not be null");
        Objects.requireNonNull(category, "category must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
        if (key.isBlank()) throw new IllegalArgumentException("key must not be blank");
        if (tenantId.isBlank()) throw new IllegalArgumentException("tenantId must not be blank");
        if (version < 0) throw new IllegalArgumentException("version must be non-negative");
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        if (expiresAt != null && !expiresAt.isAfter(createdAt)) {
            throw new IllegalArgumentException("expiresAt must be after createdAt");
        }
    }
}
