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
- cache-server-bootstrap: Spring Boot Gateway runtime, Redis/Oracle integration and Flyway migrations.
- docs/: architecture and security decisions.
- .github/workflows/ci.yml: Maven verification.

## Run locally
Requirements: JDK 21, Maven 3.9+, Docker.

```bash
docker compose up -d redis
mvn --batch-mode verify
mvn -pl cache-server-bootstrap -am spring-boot:run
```

Set BACKEND_BASE_URL, REDIS_HOST, ORACLE_JDBC_URL, ORACLE_USERNAME and ORACLE_PASSWORD for your environment. Oracle migrations are disabled by default until the database is configured.

The sample Gateway route forwards /backend/** to the configured backend. Do not expose arbitrary destination URLs to callers.

## Critical limitation
A proxy cannot automatically externalize arbitrary in-process JVM state, Hibernate persistence contexts, open database transactions, ThreadLocal values, local files or application-specific workflow state. Those require backend-side adapters/contracts. Never move an open DB transaction or Hibernate session into Redis.

See docs/architecture.md and docs/security.md.
