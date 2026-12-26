package io.cacheserver.idempotency;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class IdempotencyServiceTest {
    private final IdempotencyService service =
            new IdempotencyService(null, null, Duration.ofDays(7), Duration.ofMinutes(2));

    @Test
    void rejectsBlankTenant() {
        assertThrows(IllegalArgumentException.class,
                () -> service.reserve(" ", "key-1", "hash"));
    }

    @Test
    void rejectsIdempotencyKeyLongerThanOracleColumn() {
        assertThrows(IllegalArgumentException.class,
                () -> service.reserve("tenant-a", "k".repeat(201), "hash"));
    }

    @Test
    void rejectsRequestHashLongerThanOracleColumn() {
        assertThrows(IllegalArgumentException.class,
                () -> service.reserve("tenant-a", "key-1", "h".repeat(129)));
    }

    @Test
    void rejectsInvalidHttpResponseCode() {
        assertThrows(IllegalArgumentException.class,
                () -> service.complete("tenant-a", "key-1", "hash", 99, null, "{}"));
    }

    @Test
    void rejectsOversizedReplayPayload() {
        assertThrows(IllegalArgumentException.class,
                () -> service.complete("tenant-a", "key-1", "hash", 200, null, "x".repeat(1_000_001)));
    }

    @Test
    void rejectsMissingTransactionalCallback() {
        assertThrows(IllegalArgumentException.class,
                () -> service.executeOnce("tenant-a", "key-1", "hash", null));
    }

    @Test
    void rejectsZeroReservationLease() {
        assertThrows(IllegalArgumentException.class,
                () -> new IdempotencyService(null, null, Duration.ofDays(7), Duration.ZERO));
    }

    @Test
    void rejectsReservationLeaseNotShorterThanRetention() {
        assertThrows(IllegalArgumentException.class,
                () -> new IdempotencyService(null, null, Duration.ofMinutes(2), Duration.ofMinutes(2)));
    }

    @Test
    void rejectsZeroRetention() {
        assertThrows(IllegalArgumentException.class,
                () -> new IdempotencyService(null, null, Duration.ZERO, Duration.ofMinutes(2)));
    }
}
