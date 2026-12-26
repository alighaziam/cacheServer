package io.cacheserver.idempotency;

import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/** Durable idempotency reservation backed by Oracle through StateStoreRouter. */
@Service
public class IdempotencyService {
    public enum Status { RESERVED, IN_PROGRESS, COMPLETED, FAILED }
    public record Reservation(Status status, StateRecord record) {}

    private final StateStore stateStore;
    private final Duration retention;

    public IdempotencyService(StateStore stateStore,
            @Value("${cacheserver.idempotency.retention:P7D}") Duration retention) {
        if (retention.isNegative() || retention.isZero()) {
            throw new IllegalArgumentException("Idempotency retention must be positive");
        }
        this.stateStore = stateStore;
        this.retention = retention;
    }

    public CompletionStage<Reservation> reserve(String tenantId, String idempotencyKey, String requestHash) {
        validate(tenantId, "tenantId");
        validate(idempotencyKey, "idempotencyKey");
        validate(requestHash, "requestHash");
        return stateStore.find(tenantId, StateCategory.IDEMPOTENCY_RECORD, idempotencyKey)
                .thenCompose(existing -> {
                    if (existing.isPresent()) {
                        return CompletableFuture.completedFuture(resolve(existing.get(), requestHash));
                    }
                    return createReservation(tenantId, idempotencyKey, requestHash);
                });
    }

    public CompletionStage<StateRecord> complete(String tenantId, String idempotencyKey,
            String requestHash, String responseReference) {
        return transition(tenantId, idempotencyKey, requestHash, "COMPLETED", responseReference);
    }

    public CompletionStage<StateRecord> fail(String tenantId, String idempotencyKey,
            String requestHash, String failureReference) {
        return transition(tenantId, idempotencyKey, requestHash, "FAILED", failureReference);
    }

    private CompletionStage<Reservation> createReservation(String tenantId, String key, String hash) {
        Instant now = Instant.now();
        StateRecord record = new StateRecord(key, tenantId, StateCategory.IDEMPOTENCY_RECORD, 0,
                now, now.plus(retention), Map.of("requestHash", hash, "status", "IN_PROGRESS"));
        return stateStore.create(record).thenApply(created -> new Reservation(Status.RESERVED, created))
                .exceptionallyCompose(error -> stateStore.find(tenantId, StateCategory.IDEMPOTENCY_RECORD, key)
                        .thenCompose(existing -> {
                            if (existing.isPresent()) {
                                return CompletableFuture.completedFuture(resolve(existing.get(), hash));
                            }
                            return CompletableFuture.failedFuture(unwrap(error));
                        }));
    }

    private CompletionStage<StateRecord> transition(String tenantId, String key, String hash,
            String nextStatus, String reference) {
        return stateStore.find(tenantId, StateCategory.IDEMPOTENCY_RECORD, key).thenCompose(found -> {
            if (found.isEmpty()) return CompletableFuture.failedFuture(
                    new IllegalStateException("Idempotency reservation does not exist"));
            StateRecord current = found.get();
            if (!hash.equals(current.attributes().get("requestHash"))) {
                return CompletableFuture.failedFuture(new IllegalArgumentException(
                        "Idempotency key was already used with a different request hash"));
            }
            String status = current.attributes().get("status");
            if ("COMPLETED".equals(status)) {
                if ("COMPLETED".equals(nextStatus)
                        && java.util.Objects.equals(reference, current.attributes().get("responseReference"))) {
                    return CompletableFuture.completedFuture(current);
                }
                return CompletableFuture.failedFuture(new IllegalStateException("Completed idempotency record is immutable"));
            }
            if (!"IN_PROGRESS".equals(status)) {
                return CompletableFuture.failedFuture(new IllegalStateException("Idempotency record is not in progress"));
            }
            Map<String, String> attributes = new HashMap<>(current.attributes());
            attributes.put("status", nextStatus);
            if (reference != null && !reference.isBlank()) attributes.put("responseReference", reference);
            StateRecord updated = new StateRecord(current.key(), current.tenantId(), current.category(),
                    current.version() + 1, current.createdAt(), current.expiresAt(), attributes);
            return stateStore.update(updated, current.version());
        });
    }

    private Reservation resolve(StateRecord record, String requestHash) {
        if (!requestHash.equals(record.attributes().get("requestHash"))) {
            throw new IllegalArgumentException("Idempotency key was already used with a different request hash");
        }
        String status = record.attributes().get("status");
        Status result = switch (status == null ? "" : status) {
            case "COMPLETED" -> Status.COMPLETED;
            case "FAILED" -> Status.FAILED;
            default -> Status.IN_PROGRESS;
        };
        return new Reservation(result, record);
    }

    private static void validate(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is required");
    }

    private static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }
}
