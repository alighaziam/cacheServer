package io.cacheserver.outbox;

import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class OutboxServiceTest {
    private final OutboxService service = new OutboxService(null, null, new ObjectMapper());

    @Test
    void rejectsBlankTenantBeforeOpeningTransaction() {
        assertThrows(IllegalArgumentException.class,
                () -> service.append(" ", "ORDER", "123", "ORDER_CREATED", java.util.Map.of(), null));
    }

    @Test
    void rejectsOverlongDeduplicationKey() {
        assertThrows(IllegalArgumentException.class,
                () -> service.append("tenant-a", "ORDER", "123", "ORDER_CREATED",
                        java.util.Map.of(), "x".repeat(201)));
    }

    @Test
    void rejectsMissingPayload() {
        assertThrows(NullPointerException.class,
                () -> service.append("tenant-a", "ORDER", "123", "ORDER_CREATED", null, null));
    }
}
