package io.cacheserver.core.state;

/** Raised when an optimistic state update was based on a stale version. */
public final class StateVersionConflictException extends RuntimeException {
    private final long expectedVersion;
    private final long actualVersion;

    public StateVersionConflictException(long expectedVersion, long actualVersion) {
        super("State version conflict: expected " + expectedVersion + " but was " + actualVersion);
        this.expectedVersion = expectedVersion;
        this.actualVersion = actualVersion;
    }

    public long expectedVersion() { return expectedVersion; }
    public long actualVersion() { return actualVersion; }
}
