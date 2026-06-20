# ADR-005: FastAPI as Service Framework

**Status**: Accepted  
**Date**: 2024-01-15

---

## Context

Backend services require an HTTP framework for REST APIs. Evaluated: Django REST Framework, FastAPI, Flask, aiohttp.

---

## Decision

**FastAPI** with **asyncio** event loop for all services.

---

## Rationale

### Performance

FastAPI is built on Starlette (ASGI) with Pydantic v2 validation. Benchmarks show FastAPI handles 50,000+ req/sec on a single process — comparable to Go frameworks, significantly outperforming Django DRF (async-limited) and Flask (WSGI/sync).

For payment APIs where P99 latency < 200ms matters, the async foundation means I/O operations (DB queries, Redis calls, gateway HTTP) don't block other requests. A 150ms gateway API call in Flask blocks the thread. In FastAPI, it releases the event loop to serve 1,000 other requests while waiting.

### Type Safety and Validation

Pydantic v2 models provide:
- Runtime validation with compile-time hints
- Automatic OpenAPI schema generation
- JSON serialization/deserialization with zero boilerplate
- Field-level validators for PCI-sensitive data (e.g., card number format)

This eliminates an entire class of bugs where malformed merchant input reaches business logic.

### Developer Experience

- Auto-generated interactive API docs (Swagger UI, ReDoc)
- Dependency injection system — clean separation of auth, DB sessions, rate limiting
- Native async/await — no Celery needed for concurrent I/O

---

## Consequences

- **Positive**: Native async, auto-OpenAPI docs, Pydantic validation, high throughput
- **Negative**: Smaller ecosystem than Django; async mistakes (blocking calls in async context) cause latency spikes
- **Mitigation**: `anyio` for sync-to-async bridges; `asyncpg` for native async PostgreSQL
