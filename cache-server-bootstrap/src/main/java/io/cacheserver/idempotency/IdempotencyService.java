package io.cacheserver.idempotency;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.Assert;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Oracle-backed idempotency store with lease-based recovery for abandoned reservations.
 * The row lock held during executeOnce prevents a live business transaction from being reclaimed.
 */
@Service
public class IdempotencyService {
    public enum Status { RESERVED, IN_PROGRESS, COMPLETED, FAILED }

    public record Reservation(
            Status status,
            String tenantId,
            String idempotencyKey,
            String requestHash,
            Integer responseCode,
            String responseReference,
            String responsePayload,
            String claimToken) {
    }

    public record TransactionalResponse<T>(
            T value, Integer responseCode, String responseReference, String responsePayload) {
    }

    public record Execution<T>(T value, Reservation reservation, boolean replayed) {
    }

    @FunctionalInterface
    public interface TransactionalOperation<T> {
        TransactionalResponse<T> execute() throws Exception;
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final Duration retention;
    private final Duration reservationLease;

    public IdempotencyService(JdbcTemplate jdbc, TransactionTemplate transactions,
            @Value("${cacheserver.idempotency.retention:P7D}") Duration retention,
            @Value("${cacheserver.idempotency.reservation-lease:PT2M}") Duration reservationLease) {
        if (retention == null || retention.isNegative() || retention.isZero()) {
            throw new IllegalArgumentException("Idempotency retention must be positive");
        }
        if (reservationLease == null || reservationLease.isNegative()
                || reservationLease.isZero() || reservationLease.compareTo(retention) >= 0) {
            throw new IllegalArgumentException("Reservation lease must be positive and shorter than retention");
        }
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.retention = retention;
        this.reservationLease = reservationLease;
    }

    public CompletionStage<Reservation> reserve(String tenantId, String idempotencyKey, String requestHash) {
        validateIdentity(tenantId, idempotencyKey, requestHash);
        return Mono.fromCallable(() -> reserveBlocking(tenantId, idempotencyKey, requestHash))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    /**
     * Reservation is committed before the business transaction. The row is then locked FOR UPDATE
     * for the full business transaction, preventing lease reclamation while the callback is alive.
     * If the process dies, Oracle releases the lock and a retry may reclaim the row after its lease.
     * The claim token fences a stale process from completing a reservation reclaimed by another one.
     */
    public <T> Execution<T> executeOnce(
            String tenantId, String key, String requestHash, TransactionalOperation<T> operation) {
        validateIdentity(tenantId, key, requestHash);
        Assert.notNull(operation, "operation must not be null");

        Reservation reservation = reserveBlocking(tenantId, key, requestHash);
        if (reservation.status() == Status.COMPLETED) {
            return new Execution<>(null, reservation, true);
        }
        if (reservation.status() != Status.RESERVED) {
            throw new IdempotencyInProgressException(
                    "An operation with this tenant and idempotency key is already " + reservation.status());
        }

        return transactions.execute(status -> {
            lockAndVerifyClaim(tenantId, key, requestHash, reservation.claimToken());
            try {
                TransactionalResponse<T> response = java.util.Objects.requireNonNull(
                        operation.execute(), "transactional operation response");
                validateResponse(response.responseCode(), response.responseReference(), response.responsePayload());
                int changed = jdbc.update("""
                    UPDATE CS_IDEMPOTENCY
                       SET STATUS = 'COMPLETED', RESPONSE_CODE = ?, RESPONSE_REF = ?,
                           RESPONSE_PAYLOAD = ?, UPDATED_AT = SYSTIMESTAMP,
                           CLAIM_TOKEN = NULL, LEASE_UNTIL = NULL
                     WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND REQUEST_HASH = ?
                       AND STATUS = 'IN_PROGRESS' AND CLAIM_TOKEN = ?
                    """, response.responseCode(), response.responseReference(), response.responsePayload(),
                        tenantId, key, requestHash, reservation.claimToken());
                if (changed != 1) {
                    throw new IllegalStateException("Idempotency reservation claim was lost");
                }
                Reservation completed = new Reservation(Status.COMPLETED, tenantId, key, requestHash,
                        response.responseCode(), response.responseReference(), response.responsePayload(), null);
                return new Execution<>(response.value(), completed, false);
            } catch (RuntimeException exception) {
                throw exception;
            } catch (Exception exception) {
                throw new IllegalStateException("Idempotent business operation failed", exception);
            }
        });
    }

    public CompletionStage<Reservation> complete(String tenantId, String key, String requestHash,
            String responseReference) {
        return complete(tenantId, key, requestHash, null, responseReference, null);
    }

    public CompletionStage<Reservation> complete(String tenantId, String key, String requestHash,
            Integer responseCode, String responseReference, String responsePayload) {
        validateIdentity(tenantId, key, requestHash);
        validateResponse(responseCode, responseReference, responsePayload);
        return Mono.fromCallable(() -> transition(tenantId, key, requestHash, Status.COMPLETED,
                        responseCode, responseReference, responsePayload))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    public CompletionStage<Reservation> fail(String tenantId, String key, String requestHash,
            String failureReference) {
        validateIdentity(tenantId, key, requestHash);
        if (failureReference != null && failureReference.length() > 500) {
            throw new IllegalArgumentException("failureReference must be at most 500 characters");
        }
        return Mono.fromCallable(() -> transition(tenantId, key, requestHash, Status.FAILED,
                        null, failureReference, null))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    public CompletionStage<Optional<Reservation>> replay(String tenantId, String key, String requestHash) {
        validateIdentity(tenantId, key, requestHash);
        return Mono.fromCallable(() -> {
            Optional<Reservation> found = find(tenantId, key);
            if (found.isEmpty()) return Optional.<Reservation>empty();
            Reservation current = found.get();
            verifyHash(current, requestHash);
            return current.status() == Status.COMPLETED ? found : Optional.<Reservation>empty();
        }).subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    private Reservation reserveBlocking(String tenantId, String key, String hash) {
        String newClaimToken = UUID.randomUUID().toString();
        try {
            return transactions.execute(status -> {
                jdbc.update("""
                    DELETE FROM CS_IDEMPOTENCY
                     WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND EXPIRES_AT < SYSTIMESTAMP
                    """, tenantId, key);
                jdbc.update("""
                    INSERT INTO CS_IDEMPOTENCY
                      (TENANT_ID, IDEMPOTENCY_KEY, REQUEST_HASH, STATUS, CREATED_AT, UPDATED_AT,
                       EXPIRES_AT, CLAIM_TOKEN, LEASE_UNTIL)
                    VALUES (?, ?, ?, 'IN_PROGRESS', SYSTIMESTAMP, SYSTIMESTAMP,
                            SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'), ?,
                            SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'))
                    """, tenantId, key, hash, retention.toSeconds(), newClaimToken, reservationLease.toSeconds());
                return new Reservation(Status.RESERVED, tenantId, key, hash, null, null, null, newClaimToken);
            });
        } catch (DuplicateKeyException duplicate) {
            Reservation existing = find(tenantId, key).orElseThrow(() -> duplicate);
            verifyHash(existing, hash);
            if (existing.status() != Status.IN_PROGRESS) return existing;

            // Conditional update is the recovery arbiter. If a live executeOnce holds the row lock,
            // this waits; after commit the predicate no longer matches. After a crash, the lease
            // is expired and the update safely assigns a fresh fencing token.
            int reclaimed = transactions.execute(status -> jdbc.update("""
                UPDATE CS_IDEMPOTENCY
                   SET CLAIM_TOKEN = ?, LEASE_UNTIL = SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'),
                       UPDATED_AT = SYSTIMESTAMP
                 WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND REQUEST_HASH = ?
                   AND STATUS = 'IN_PROGRESS' AND LEASE_UNTIL < SYSTIMESTAMP
                """, newClaimToken, reservationLease.toSeconds(), tenantId, key, hash));
            if (reclaimed != null && reclaimed == 1) {
                return new Reservation(Status.RESERVED, tenantId, key, hash, null, null, null, newClaimToken);
            }
            return find(tenantId, key).orElseThrow(() -> duplicate);
        }
    }

    private void lockAndVerifyClaim(String tenantId, String key, String hash, String claimToken) {
        String storedToken = jdbc.queryForObject("""
            SELECT CLAIM_TOKEN
              FROM CS_IDEMPOTENCY
             WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND REQUEST_HASH = ?
               AND STATUS = 'IN_PROGRESS' AND LEASE_UNTIL > SYSTIMESTAMP
             FOR UPDATE
            """, String.class, tenantId, key, hash);
        if (!java.util.Objects.equals(storedToken, claimToken)) {
            throw new IdempotencyInProgressException("Idempotency reservation lease expired or was reclaimed");
        }
    }

    private Reservation transition(String tenantId, String key, String hash, Status next,
            Integer responseCode, String responseReference, String responsePayload) {
        return transactions.execute(status -> {
            Optional<Reservation> found = find(tenantId, key);
            if (found.isEmpty()) throw new IllegalStateException("Idempotency reservation does not exist");
            Reservation current = found.get();
            verifyHash(current, hash);
            if (current.status() == Status.COMPLETED) {
                if (next == Status.COMPLETED && sameResponse(current, responseCode, responseReference, responsePayload)) {
                    return current;
                }
                throw new IllegalStateException("Completed idempotency record is immutable");
            }
            if (current.status() != Status.IN_PROGRESS) {
                throw new IllegalStateException("Idempotency record is not in progress");
            }
            int changed = jdbc.update("""
                UPDATE CS_IDEMPOTENCY
                   SET STATUS = ?, RESPONSE_CODE = ?, RESPONSE_REF = ?, RESPONSE_PAYLOAD = ?,
                       UPDATED_AT = SYSTIMESTAMP, CLAIM_TOKEN = NULL, LEASE_UNTIL = NULL
                 WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND REQUEST_HASH = ? AND STATUS = 'IN_PROGRESS'
                """, next.name(), responseCode, responseReference, responsePayload, tenantId, key, hash);
            if (changed != 1) throw new IllegalStateException("Idempotency reservation changed concurrently");
            return new Reservation(next, tenantId, key, hash, responseCode, responseReference, responsePayload, null);
        });
    }

    private Optional<Reservation> find(String tenantId, String key) {
        return jdbc.query("""
            SELECT REQUEST_HASH, STATUS, RESPONSE_CODE, RESPONSE_REF, RESPONSE_PAYLOAD, CLAIM_TOKEN
              FROM CS_IDEMPOTENCY
             WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND EXPIRES_AT >= SYSTIMESTAMP
            """, (rs, row) -> new Reservation(
                Status.valueOf(rs.getString("STATUS")), tenantId, key, rs.getString("REQUEST_HASH"),
                (rs.getObject("RESPONSE_CODE") == null ? null : rs.getInt("RESPONSE_CODE")),
                rs.getString("RESPONSE_REF"), rs.getString("RESPONSE_PAYLOAD"), rs.getString("CLAIM_TOKEN")),
                tenantId, key).stream().findFirst();
    }

    private static boolean sameResponse(Reservation current, Integer code, String reference, String payload) {
        return java.util.Objects.equals(current.responseCode(), code)
                && java.util.Objects.equals(current.responseReference(), reference)
                && java.util.Objects.equals(current.responsePayload(), payload);
    }

    private static void validateResponse(Integer responseCode, String responseReference, String responsePayload) {
        if (responseCode != null && (responseCode < 100 || responseCode > 599)) {
            throw new IllegalArgumentException("responseCode must be between 100 and 599");
        }
        if (responsePayload != null && responsePayload.length() > 1_000_000) {
            throw new IllegalArgumentException("responsePayload must be at most 1,000,000 characters");
        }
        if (responseReference != null && responseReference.length() > 500) {
            throw new IllegalArgumentException("responseReference must be at most 500 characters");
        }
    }

    private static void verifyHash(Reservation current, String hash) {
        if (!hash.equals(current.requestHash())) {
            throw new IllegalArgumentException("Idempotency key was already used with a different request hash");
        }
    }

    private static void validateIdentity(String tenantId, String key, String hash) {
        requireText(tenantId, "tenantId", 100);
        requireText(key, "idempotencyKey", 200);
        requireText(hash, "requestHash", 128);
    }

    private static void requireText(String value, String name, int maxLength) {
        if (value == null || value.isBlank() || value.length() > maxLength) {
            throw new IllegalArgumentException(name + " must be non-blank and at most " + maxLength + " characters");
        }
    }
}
