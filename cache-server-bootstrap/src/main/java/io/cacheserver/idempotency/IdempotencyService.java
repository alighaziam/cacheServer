package io.cacheserver.idempotency;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Oracle-backed idempotency store. A unique (tenant,key) constraint arbitrates
 * concurrent first requests; response data is persisted for deterministic replay.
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
            String responsePayload) {
    }

    /** A business result and the exact response representation persisted for replay. */
    public record TransactionalResponse<T>(
            T value, Integer responseCode, String responseReference, String responsePayload) {
    }

    /** replayed=true means value is null and the persisted response fields must be returned. */
    public record Execution<T>(T value, Reservation reservation, boolean replayed) {
    }

    @FunctionalInterface
    public interface TransactionalOperation<T> {
        TransactionalResponse<T> execute() throws Exception;
    }

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final Duration retention;

    public IdempotencyService(JdbcTemplate jdbc, TransactionTemplate transactions,
            @Value("${cacheserver.idempotency.retention:P7D}") Duration retention) {
        if (retention == null || retention.isNegative() || retention.isZero()) {
            throw new IllegalArgumentException("Idempotency retention must be positive");
        }
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.retention = retention;
    }

    public CompletionStage<Reservation> reserve(String tenantId, String idempotencyKey, String requestHash) {
        validateIdentity(tenantId, idempotencyKey, requestHash);
        return Mono.fromCallable(() -> reserveBlocking(tenantId, idempotencyKey, requestHash))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    /**
     * Executes the business operation and stores its response in one Oracle transaction.
     *
     * The initial reservation is committed first so concurrent requests can observe IN_PROGRESS.
     * The callback must perform its business writes using the same DataSource/transaction manager.
     * OutboxService.append participates in this transaction when it uses the application's
     * shared TransactionTemplate. A thrown exception rolls back business writes, outbox inserts
     * and the COMPLETED transition together.
     *
     * A replay returns value=null; the caller must return the persisted response fields instead.
     * IN_PROGRESS and FAILED reservations are deliberately not executed a second time.
     */
    public <T> Execution<T> executeOnce(
            String tenantId, String key, String requestHash, TransactionalOperation<T> operation) {
        validateIdentity(tenantId, key, requestHash);
        java.util.Objects.requireNonNull(operation, "operation");

        Reservation reservation = reserveBlocking(tenantId, key, requestHash);
        if (reservation.status() == Status.COMPLETED) {
            return new Execution<>(null, reservation, true);
        }
        if (reservation.status() != Status.RESERVED) {
            throw new IdempotencyInProgressException(
                    "An operation with this tenant and idempotency key is already " + reservation.status());
        }

        return transactions.execute(status -> {
            try {
                TransactionalResponse<T> response = java.util.Objects.requireNonNull(
                        operation.execute(), "transactional operation response");
                validateResponse(response.responseCode(), response.responseReference(), response.responsePayload());
                int changed = jdbc.update("""
                    UPDATE CS_IDEMPOTENCY
                       SET STATUS = 'COMPLETED', RESPONSE_CODE = ?, RESPONSE_REF = ?,
                           RESPONSE_PAYLOAD = ?, UPDATED_AT = SYSTIMESTAMP
                     WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND REQUEST_HASH = ?
                       AND STATUS = 'IN_PROGRESS'
                    """, response.responseCode(), response.responseReference(), response.responsePayload(),
                        tenantId, key, requestHash);
                if (changed != 1) {
                    throw new IllegalStateException("Idempotency reservation changed concurrently");
                }
                Reservation completed = new Reservation(Status.COMPLETED, tenantId, key, requestHash,
                        response.responseCode(), response.responseReference(), response.responsePayload());
                return new Execution<>(response.value(), completed, false);
            } catch (RuntimeException exception) {
                throw exception;
            } catch (Exception exception) {
                throw new IllegalStateException("Idempotent business operation failed", exception);
            }
        });
    }

    /** Backward-compatible completion when only an external response reference is retained. */
    public CompletionStage<Reservation> complete(String tenantId, String key, String requestHash,
            String responseReference) {
        return complete(tenantId, key, requestHash, null, responseReference, null);
    }

    /** Persist the response needed to replay the original HTTP result. */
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

    /** Returns the stored result only after successful completion and hash verification. */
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
        try {
            return transactions.execute(status -> {
                // Expired keys may be reused; deletion and insertion are one transaction.
                jdbc.update("""
                    DELETE FROM CS_IDEMPOTENCY
                     WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND EXPIRES_AT < SYSTIMESTAMP
                    """, tenantId, key);
                jdbc.update("""
                    INSERT INTO CS_IDEMPOTENCY
                      (TENANT_ID, IDEMPOTENCY_KEY, REQUEST_HASH, STATUS, CREATED_AT, UPDATED_AT, EXPIRES_AT)
                    VALUES (?, ?, ?, 'IN_PROGRESS', SYSTIMESTAMP, SYSTIMESTAMP,
                            SYSTIMESTAMP + NUMTODSINTERVAL(?, 'SECOND'))
                    """, tenantId, key, hash, retention.toSeconds());
                return new Reservation(Status.RESERVED, tenantId, key, hash, null, null, null);
            });
        } catch (DuplicateKeyException duplicate) {
            Reservation existing = find(tenantId, key).orElseThrow(() -> duplicate);
            verifyHash(existing, hash);
            return existing;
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
                       UPDATED_AT = SYSTIMESTAMP
                 WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND REQUEST_HASH = ? AND STATUS = 'IN_PROGRESS'
                """, next.name(), responseCode, responseReference, responsePayload, tenantId, key, hash);
            if (changed != 1) throw new IllegalStateException("Idempotency reservation changed concurrently");
            return new Reservation(next, tenantId, key, hash, responseCode, responseReference, responsePayload);
        });
    }

    private Optional<Reservation> find(String tenantId, String key) {
        return jdbc.query("""
            SELECT REQUEST_HASH, STATUS, RESPONSE_CODE, RESPONSE_REF, RESPONSE_PAYLOAD
              FROM CS_IDEMPOTENCY
             WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ? AND EXPIRES_AT >= SYSTIMESTAMP
            """, (rs, row) -> new Reservation(
                Status.valueOf(rs.getString("STATUS")), tenantId, key, rs.getString("REQUEST_HASH"),
                (rs.getObject("RESPONSE_CODE") == null ? null : rs.getInt("RESPONSE_CODE")), rs.getString("RESPONSE_REF"),
                rs.getString("RESPONSE_PAYLOAD")), tenantId, key).stream().findFirst();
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
