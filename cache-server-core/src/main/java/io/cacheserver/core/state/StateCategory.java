package io.cacheserver.core.state;
/** Describes where a state item belongs in the distributed-state model. */
public enum StateCategory {
 SESSION, REQUEST_CONTEXT, CACHE_ENTRY, IDEMPOTENCY_RECORD, DISTRIBUTED_LOCK, WORKFLOW, BUSINESS, AUDIT, OUTBOX, TENANT_CONFIGURATION
}
