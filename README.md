# CacheServer

A Spring Boot-based transparent reverse proxy and distributed state middleware designed to help existing stateful backend applications scale horizontally.

## Architecture decisions

- Proxy model: transparent reverse proxy.
- State coverage: all state categories through explicit adapters and state contracts where automatic extraction is not possible.
- Durable persistence: Oracle Database.
- Fast and ephemeral state: Redis.
- Runtime architecture: modular monolith, designed for horizontal scaling.

## Important boundary

A network proxy cannot automatically externalize arbitrary in-process state, Hibernate persistence contexts, open database transactions, `ThreadLocal` values, local files, or application-specific workflow state. These require explicit application-side adapters or contracts. Database transactions remain within the database transaction boundary; Redis is not the source of truth for durable business data.

## Planned foundation

The initial implementation will establish the Maven multi-module structure, core contracts, Oracle migrations, Redis integration, proxy protocol layer, security, observability, and automated tests.

## Status

Project initialization.