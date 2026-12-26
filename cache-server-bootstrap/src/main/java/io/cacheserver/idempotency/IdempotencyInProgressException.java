package io.cacheserver.idempotency;

/** Signals that a matching idempotent request is already being processed or needs operator recovery. */
public final class IdempotencyInProgressException extends RuntimeException {
    public IdempotencyInProgressException(String message) {
        super(message);
    }
}
