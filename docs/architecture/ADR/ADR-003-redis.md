# ADR-003: Redis for Caching and Distributed Coordination

**Status**: Accepted  
**Date**: 2024-01-15  
**Deciders**: Principal Architect, Staff Engineer

---

## Context

Multiple services need:
1. **Idempotency enforcement** — "has this payment already been processed?"
2. **Rate limiting** — "has this merchant exceeded 1,000 req/min?"
3. **Session/token caching** — JWT blacklisting, merchant session state
4. **Distributed locking** — prevent concurrent processing of same payment
5. **Hot data caching** — merchant configs read on every transaction

Evaluated: Memcached, Redis, DynamoDB, in-process cache (e.g., LRU maps).

---

## Decision

**Redis 7.x** (ElastiCache with cluster mode enabled) for caching, distributed locking, idempotency, and rate limiting.

---

## Rationale

### Idempotency at 1M TPS

When a client retries a payment request with the same idempotency key, the server must return the *original* response — not process it again. The check must be:

1. **Atomic**: read-and-set in one operation (no TOCTOU race)
2. **Fast**: < 1ms — this is on the critical path of every payment
3. **Distributed**: every Payment Service pod must see the same state

Redis `SET key value NX PX ttl` is atomic, sub-millisecond, and distributed. PostgreSQL could work, but at 1,000 TPS you'd add a DB round-trip to every request. Redis is the right tool.

### Rate Limiting — Sliding Window with Redis

The sliding window rate limiter requires:
- Counting requests in a rolling window per (merchant_id, endpoint)
- Atomic increment with TTL reset
- Sub-millisecond execution

Redis `ZADD` + `ZRANGEBYSCORE` + `ZREMRANGEBYSCORE` implements the sliding window atomically via Lua scripts. No other store offers this combination.

### Why NOT Memcached

Memcached has no atomic operations beyond CAS, no pub/sub, no sorted sets. It cannot implement distributed locking (Redlock), sliding window rate limiting, or sorted leaderboards. It's a simple key-value cache — insufficient for our use cases.

### Why NOT In-Process Cache

In-process caches (e.g., `functools.lru_cache`) don't share state across pods. In a 50-pod Payment Service deployment, merchant config changes only propagate when each pod's cache expires. With a 5-minute TTL, you have 5 minutes of inconsistency. For rate limiting, in-process means per-pod limits — a merchant can hit 50 pods simultaneously and bypass rate limits.

### Redis Use Cases

| Use Case | Redis Pattern | TTL |
|----------|--------------|-----|
| Idempotency check | SET NX (set if not exists) | 24 hours |
| Rate limiting | Sorted Set sliding window | Rolling 60s |
| JWT blacklist | SET with TTL | Token expiry |
| Merchant config cache | Hash GET/SET | 5 minutes |
| Distributed lock | Redlock (SET NX + Lua) | Operation timeout |
| Session state | Hash | 30 minutes |
| Gateway health cache | String | 10 seconds |

---

## Consequences

### Positive
- Sub-millisecond latency for all coordination operations
- Native data structures (sorted sets, hashes) simplify implementation
- ElastiCache cluster mode: auto-sharding across 6 shards
- Redis pub/sub for cache invalidation events

### Negative
- Redis is in-memory — cost scales with data size
- Cluster mode requires client-side sharding awareness
- Not a durable store — Redis restart loses data (acceptable for cache)

### Mitigations
- Idempotency keys stored in both Redis (fast path) and PostgreSQL (recovery path)
- ElastiCache Multi-AZ with automatic failover (< 60s)
- Memory optimization: compress merchant configs before caching
