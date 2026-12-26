# CacheServer

CacheServer is a Spring Boot-based transparent reverse proxy and distributed-state middleware intended to help existing stateful backend applications scale horizontally.

## Decisions
- Transparent reverse proxy at the network boundary.
- All state categories are in scope, with explicit application adapters where state is not observable at the proxy.
- Redis for fast/ephemeral state; Oracle for durable state and records.
- Modular monolith first; horizontally scalable runtime.
- Java 21 baseline for a conservative toolchain. Revisit Java 25 after validating the complete Spring Boot / Spring Cloud / driver matrix.

## Repository layout
- cache-server-core: framework-independent state contracts.
- cache-server-bootstrap: Spring Boot Gateway runtime, Redis/Oracle adapters, session/idempotency services with response replay, security and optional Oracle outbox dispatcher.
- docs/: architecture, security and state storage decisions.
- .github/workflows/ci.yml: Maven verification.

## Run locally
Requirements: JDK 21, Maven 3.9+, Docker, Redis and Oracle Database.

```bash
docker compose up -d redis
mvn --batch-mode verify
mvn -pl cache-server-bootstrap -am spring-boot:run
```

Set BACKEND_BASE_URL, REDIS_HOST, ORACLE_JDBC_URL, ORACLE_USERNAME and ORACLE_PASSWORD for your environment. Oracle migrations are disabled by default until the database is configured. Set FLYWAY_ENABLED=true only after reviewing the migration target.

The Oracle retention cleanup is disabled by default. Enable it with RETENTION_ENABLED=true after reviewing the retention policy. It deletes expired Oracle state and idempotency reservations plus old PUBLISHED outbox events in bounded batches; FAILED outbox events and audit events are retained. See docs/recovery.md for the recovery matrix and retention settings.

The transactional outbox is disabled by default. To enable HTTP delivery, set OUTBOX_ENABLED=true and OUTBOX_WEBHOOK_URL to a trusted receiver. Delivery is at-least-once; receivers must deduplicate using the X-Event-ID header. The payload is sent as JSON, with tenant and event metadata in headers. Tune OUTBOX_MAX_ATTEMPTS, OUTBOX_LEASE_SECONDS and OUTBOX_POLL_INTERVAL_MS as needed.

The gateway fails closed by default. To enable authenticated routes, set SECURITY_ENABLED=true and OIDC_ISSUER_URI to a trusted OIDC issuer. Configure TENANT_CLAIM if your JWT uses a different tenant claim. Never trust a client-supplied X-Tenant-ID header.

The sample Gateway route forwards /backend/** to the configured backend. Do not expose arbitrary destination URLs to callers.

## Critical limitation
A proxy cannot automatically externalize arbitrary in-process JVM state, Hibernate persistence contexts, open database transactions, ThreadLocal values, local files or application-specific workflow state. Those require backend-side adapters/contracts. Never move an open DB transaction or Hibernate session into Redis.

See docs/architecture.md, docs/security.md, docs/state-storage.md and docs/recovery.md.
